(ns scriptum.core
  "COW branching semantics on top of Apache Lucene.

  Provides fast forking (~3-5ms), structural sharing of immutable segments,
  branch-isolated indexing/searching, snapshot retention, and explicit GC.

  Key concepts:
  - Writer: mutable handle to a branch (one per branch per JVM)
  - Snapshot: immutable DirectoryReader at a specific commit point
  - Branch: COW overlay sharing base segments with the trunk
  - GC: explicit cleanup of old snapshots respecting branch references"
  (:require [scriptum.konserve :as sk]
            [scriptum.metadata :as metadata]
            [konserve.gc-guard :as guard])
  (:import [java.io File]
           [java.lang.ref Cleaner Cleaner$Cleanable]
           [java.nio.file Path Paths]
           [java.time Instant Duration]
           [java.util IdentityHashMap]
           [org.apache.lucene.analysis Analyzer]
           [org.apache.lucene.analysis.standard StandardAnalyzer]
           [org.apache.lucene.document Document Field$Store TextField StringField
            IntField LongField FloatField DoubleField StoredField
            KnnFloatVectorField]
           [org.apache.lucene.index DirectoryReader DocValuesType FieldInfo IndexReader
            IndexableField IndexableFieldType LeafReaderContext PostingsEnum ReaderUtil
            StoredFields Term VectorSimilarityFunction]
           [org.apache.lucene.search IndexSearcher Query TermQuery TermInSetQuery PrefixQuery ConstantScoreQuery BooleanQuery
            BooleanQuery$Builder BooleanClause$Occur TopDocs ScoreDoc
            FieldDoc Sort SortField SortField$Type SortedNumericSelector$Type
            SortedNumericSortField MatchAllDocsQuery KnnFloatVectorQuery
            TopScoreDocCollectorManager]
           [org.apache.lucene.search.join BitSetProducer ParentChildrenBlockJoinQuery
            QueryBitSetProducer ScoreMode ToChildBlockJoinQuery ToParentBlockJoinSortField]
           [org.apache.lucene.queryparser.classic QueryParser MultiFieldQueryParser]
           [org.apache.lucene.store Directory FSDirectory]
           [org.apache.lucene.util BitSet BytesRef]
           [org.replikativ.scriptum BranchIndexWriter BranchedDirectory NestedQuery
            NestedQuery$InnerHitsNode]))

(defn- ->path
  "Convert a string to a java.nio.file.Path."
  ^Path [^String s]
  (Paths/get s (make-array String 0)))

;; --- ScriptumWriter wrapper ---

(defrecord ScriptumWriter [writer metadata-index backing]
  ;; `backing` is nil for a directory-backed index and
  ;; `{:store s :cache c :directory d}` for a store-backed one. Everything a
  ;; writer does to DOCUMENTS is pure Lucene and identical either way; only
  ;; branch TOPOLOGY — fork, branch discovery, collection — differs, because a
  ;; branch is a directory in one model and a manifest in the other.
  )

(defonce ^:private ^Cleaner snapshot-cleaner (Cleaner/create))
(defonce ^:private snapshot-resource-lock (Object.))
(defonce ^:private ^IdentityHashMap snapshot-resources (IdentityHashMap.))

(defrecord StoreSnapshotResource [store resource-key directory reader refs])

(defn- release-snapshot-resource! [^StoreSnapshotResource resource]
  (locking snapshot-resource-lock
    (let [store (:store resource)
          resource-key (:resource-key resource)
          resources (.get snapshot-resources store)
          registered (get resources resource-key)]
      (when-not (identical? resource registered)
        (throw (ex-info "scriptum: snapshot lease resource is no longer registered"
                        {:snapshot-resource resource-key})))
      (if (> (long @(:refs resource)) 1)
        (swap! (:refs resource) dec)
        (try
          ;; A DirectoryReader retains the Directory, so release it first.
          (try
            (.close ^DirectoryReader (:reader resource))
            (finally
              (.close ^Directory (:directory resource))))
          (finally
            (let [remaining (dissoc resources resource-key)]
              (if (seq remaining)
                (.put snapshot-resources store remaining)
                (.remove snapshot-resources store)))))))))

(defrecord SnapshotLeaseCleanup [resource closed?]
  Runnable
  (run [_]
    (when (compare-and-set! closed? false true)
      (try
        (release-snapshot-resource! resource)
        ;; Cleaner fallback cannot report to a caller. Explicit close invokes
        ;; the same action synchronously and therefore still surfaces failures.
        (catch Throwable _)))))

(defrecord StoreSnapshot [snapshot-address directory reader resource cleanable*
                          closed?]
  java.io.Closeable
  (close [_]
    (locking closed?
      (when-not @closed?
        ;; Explicit close is synchronous and reports native/Lucene failures.
        (try
          (release-snapshot-resource! resource)
          (finally
            ;; Native close is not a safely retryable protocol after partial
            ;; progress. Mark this logical lease consumed either way.
            (reset! closed? true)
            (.clean ^Cleaner$Cleanable @cleanable*)))))))

(defn- snapshot-resource-key [^String cache address]
  [(.getCanonicalPath (File. cache)) address])

(defn- acquire-snapshot-resource! [store ^String cache address]
  (let [resource-key (snapshot-resource-key cache address)]
    (locking snapshot-resource-lock
      (let [resources (or (.get snapshot-resources store) {})]
        (if-let [resource (get resources resource-key)]
          (do
            (swap! (:refs resource) inc)
            resource)
          (let [^Directory directory (sk/snapshot-directory store cache address)]
            (try
              (let [resource (->StoreSnapshotResource
                              store resource-key directory
                              (DirectoryReader/open directory) (atom 1))]
                (.put snapshot-resources store (assoc resources resource-key resource))
                resource)
              (catch Throwable failure
                (.close directory)
                (throw failure)))))))))

(defn- snapshot-lease [^StoreSnapshotResource resource address]
  (let [cleanable* (atom nil)
        closed? (atom false)
        snapshot (->StoreSnapshot address (:directory resource) (:reader resource)
                                  resource cleanable* closed?)
        cleanup (->SnapshotLeaseCleanup resource closed?)]
    (try
      (reset! cleanable* (.register snapshot-cleaner snapshot cleanup))
      snapshot
      (catch Throwable failure
        (release-snapshot-resource! resource)
        (throw failure)))))

(defn generation?
  "Whether `sw` is a detached immutable-generation writer."
  [sw]
  (boolean (and (instance? ScriptumWriter sw)
                (= :generation (get-in sw [:backing :mode])))))

(defn- generation-backing
  [sw]
  (when-not (generation? sw)
    (throw (ex-info "scriptum: operation requires a detached generation"
                    {:value-type (type sw)})))
  (:backing sw))

(defrecord GenerationPublicationHold
           [store-id guard-token generation-address completed? outcome])

(defn- release-generation-guard!
  [sw]
  (let [{:keys [store-id guard-token lifecycle]} (generation-backing sw)]
    (locking guard-token
      (when-let [token @guard-token]
        (guard/done! store-id token)
        (reset! guard-token nil))
      (swap! lifecycle assoc :released? true))))

(defn- cleanup-generation-workspace!
  [sw]
  (let [{:keys [cache workspace workspace-cleaned?]} (generation-backing sw)]
    (when-not @workspace-cleaned?
      (when (sk/cleanup-detached-workspace! cache workspace)
        (reset! workspace-cleaned? true)))
    @workspace-cleaned?))

(defn store-backed?
  "Is this writer backed by a konserve store rather than a directory tree?"
  [sw]
  (boolean (and (instance? ScriptumWriter sw) (:backing sw))))

(defn ->writer
  "Extract the BranchIndexWriter from a ScriptumWriter or pass through a raw writer."
  ^BranchIndexWriter [sw-or-writer]
  (if (instance? ScriptumWriter sw-or-writer)
    (:writer sw-or-writer)
    sw-or-writer))

(defn- ->metadata-index
  "Extract the MetadataIndex from a ScriptumWriter, or nil."
  [sw-or-writer]
  (when (instance? ScriptumWriter sw-or-writer)
    (:metadata-index sw-or-writer)))

;; --- Index Lifecycle ---

(defn- tune!
  "Apply the segment-size knobs to a freshly opened writer.

  Both are live settings on Lucene's side — the merge policy re-reads its cap on
  every merge decision and the flush buffer applies to the next flush — so they
  are set after construction rather than threaded through the Java
  constructors."
  [^BranchIndexWriter writer max-merged-segment-mb ram-buffer-mb]
  (when max-merged-segment-mb (.setMaxMergedSegmentMB writer (double max-merged-segment-mb)))
  (when ram-buffer-mb (.setRAMBufferSizeMB writer (double ram-buffer-mb)))
  writer)

(defn create-index
  "Create a new branched index at the given path.

  On creation, discovers existing branches and protects their shared segments.

  Options:
    :analyzer - the Lucene Analyzer to use (default: StandardAnalyzer)
    :crypto-hash? - enable merkle hashing for commits (default: false)
    :max-merged-segment-mb - cap on a merged segment, in MB (Lucene default: 5120)
    :ram-buffer-mb - flush buffer, in MB (Lucene default: 16)

  THE TWO SIZE KNOBS ARE THE ONES THAT MATTER FOR A REMOTE STORE. Lucene's
  defaults are tuned for a local disk, where a segment is just a file and 5 GB
  costs nothing to leave lying there. Against an object store a segment is a
  blob written and read whole, so the merged-segment cap sets the peak memory a
  commit costs — konserve's S3 backing holds a blob in the heap to PUT it — and
  it has to stay clear of S3's 5 GB single-PUT limit. A few hundred MB is a
  reasonable cap there; `scriptum.konserve/remote-tuning` carries defaults.

  The flush buffer sets the other end of the distribution: it bounds segments
  created by a flush, before any merge, and so governs how small the small
  objects are.

  Returns a ScriptumWriter wrapping BranchIndexWriter + metadata index."
  ([^String path ^String branch-name]
   (create-index path branch-name {}))
  ([^String path ^String branch-name {:keys [analyzer crypto-hash?
                                             max-merged-segment-mb ram-buffer-mb]}]
   (let [base-path (->path path)
         analyzer (or analyzer (StandardAnalyzer.))
         crypto-hash (boolean crypto-hash?)
         writer (BranchIndexWriter/create base-path branch-name analyzer crypto-hash)
         mi (metadata/create-metadata-index path)]
     (tune! writer max-merged-segment-mb ram-buffer-mb)
     (->ScriptumWriter writer mi nil))))

(defn open-branch
  "Open an existing branch writer (for out-of-process branch access).

  Opens a BranchedDirectory with the base as read-only and overlay for writes.

  Options:
    :analyzer - the Lucene Analyzer to use (default: StandardAnalyzer)
    :metadata-index - shared metadata index (default: creates new one)
    :max-merged-segment-mb - cap on a merged segment, in MB (Lucene default: 5120)
    :ram-buffer-mb - flush buffer, in MB (Lucene default: 16)

  THE TWO SIZE KNOBS ARE THE ONES THAT MATTER FOR A REMOTE STORE. Lucene's
  defaults are tuned for a local disk, where a segment is just a file and 5 GB
  costs nothing to leave lying there. Against an object store a segment is a
  blob written and read whole, so the merged-segment cap sets the peak memory a
  commit costs — konserve's S3 backing holds a blob in the heap to PUT it — and
  it has to stay clear of S3's 5 GB single-PUT limit. A few hundred MB is a
  reasonable cap there; `scriptum.konserve/remote-tuning` carries defaults.

  The flush buffer sets the other end of the distribution: it bounds segments
  created by a flush, before any merge, and so governs how small the small
  objects are."
  ([^String path ^String branch-name]
   (open-branch path branch-name {}))
  ([^String path ^String branch-name {:keys [analyzer metadata-index
                                             max-merged-segment-mb ram-buffer-mb]}]
   (let [base-path (->path path)
         analyzer (or analyzer (StandardAnalyzer.))
         writer (BranchIndexWriter/open base-path branch-name analyzer)
         mi (or metadata-index (metadata/create-metadata-index path))]
     (tune! writer max-merged-segment-mb ram-buffer-mb)
     (->ScriptumWriter writer mi nil))))

(declare open-store-index)

(defn fork
  "Fork the index into a new branch. Returns the new branch writer.

  The new branch shares all existing segments with the parent.
  Cost: ~3-5ms (flush buffer + copy manifest)."
  [sw ^String new-branch-name]
  (if (store-backed? sw)
    ;; Forking a store-backed index copies a manifest — no bytes move and no
    ;; directory is created. The parent must land its buffered writes first, or
    ;; the copy names a manifest that does not yet describe them.
    (let [{:keys [store cache store-id analyzer
                  max-merged-segment-mb ram-buffer-mb]} (:backing sw)]
      ;; CHECK BEFORE COMMITTING. This committed the parent first, so a fork onto
      ;; a name that already exists left a commit point on the source and then
      ;; threw — the same defect the Java `fork` was rewritten to remove, still
      ;; here on the store path.
      (when (sk/branch-exists? store new-branch-name)
        (throw (ex-info "scriptum: branch already exists" {:branch new-branch-name})))
      (.commit (->writer sw))
      (sk/fork! store (.getBranchName (->writer sw)) new-branch-name)
      ;; CARRY THE PARENT'S GUARD ID. Dropping it left a caller who passed
      ;; `:store-id` explicitly with a parent guarded under their id and a fork
      ;; guarded under the derived one — two ids for one store, which is the
      ;; case `konserve.gc-guard` names as deleting live data, and which
      ;; measured as thousands of lost blobs and a branch that would not open.
      ;; CARRY THE PARENT'S SETTINGS, not just its guard id. A fork builds a
      ;; fresh IndexWriterConfig, so anything not passed reverts to Lucene's
      ;; defaults — including the 5 GB merged-segment cap the remote-store
      ;; guidance exists to keep clear of S3's single-PUT limit. A parent tuned
      ;; to 256 MB silently produced a fork at 5120.
      (open-store-index store cache new-branch-name
                        {:metadata-index (->metadata-index sw)
                         :store-id store-id
                         :analyzer analyzer
                         :max-merged-segment-mb max-merged-segment-mb
                         :ram-buffer-mb ram-buffer-mb}))
    (let [w (->writer sw)
          mi (->metadata-index sw)
          new-writer (.fork w new-branch-name)]
      (->ScriptumWriter new-writer mi nil))))

(defn open-store-index
  "Open `branch` of a konserve-backed index, materializing through `cache`.

  The store is the source of truth; `cache` is a derived local directory that
  may be deleted at any time — see `scriptum.konserve`. Lucene still mmaps
  local files, so a cache is required even when the store is remote; what the
  store buys is that it is the only thing that must be durable.

  Takes a CONNECTED store. A secondary index that must reconnect from a
  serialized key-map (datahike's `-sec-restore`) connects it itself and passes
  the store in — that belongs in the adapter, which owns the config, not here.

  Options:
    :analyzer - the Lucene Analyzer (default: StandardAnalyzer)
    :metadata-index - shared metadata index (default: none)
    :store-id - id for konserve.gc-guard, so a collection cannot sweep this
                index's in-flight segment writes. Defaults to the store's own
                id, which is what keeps two components on one store from
                disagreeing about its name.
    :max-merged-segment-mb / :ram-buffer-mb - see `create-index`. Against a
                remote store start from `scriptum.konserve/remote-tuning`.

  Returns a ScriptumWriter. Document operations, search, commit and readers
  behave exactly as for a directory-backed index, and `fork` and `branches`
  answer from the manifests instead of the filesystem. COLLECTION IS DIFFERENT:
  `scriptum.core/gc!` throws here and `scriptum.konserve/gc!` is the one to
  call, because a store-backed index collects by reachability and has to read
  the gc-guard's cutoff before walking, which the directory-backed collector
  does not do."
  ([store cache branch] (open-store-index store cache branch {}))
  ([store ^String cache ^String branch
    {:keys [analyzer metadata-index store-id max-merged-segment-mb ram-buffer-mb]}]
   (let [analyzer (or analyzer (StandardAnalyzer.))
         ;; Default the guard id off the store rather than making the caller
         ;; track it, so two components on one store cannot disagree about its
         ;; name — see konserve.gc-guard on why only that direction is unsafe.
         ;;
         ;; A nil id silently disables the guard — a collection then sweeps an
         ;; in-flight commit's blobs and bricks the branch — so connect the store
         ;; with `konserve.store/connect-store`, which requires a UUID `:id` and
         ;; attaches it. `konserve.filestore/connect-fs-store` carries no config
         ;; and answers nil; see `scriptum.konserve/store-id-for`.
         store-id (or store-id (sk/store-id-for store))
         ;; Where `merge-from!` records the lineage it brought in, so the next
         ;; commit can name it as a parent. It has to be created out here
         ;; because the Directory is a proxy with no way to reach into it.
         pending-parents (atom #{})
         dir (sk/konserve-directory store cache branch store-id pending-parents)
         ;; CLOSE THE DIRECTORY IF THE WRITER CANNOT BE BUILT. `createOver` takes
         ;; ownership only once it returns; if it throws — a second writer on the
         ;; branch gives LockObtainFailedException — nobody owned this Directory
         ;; and its mmap arena, and for a store-backed one the gc-guard sequence
         ;; it may have opened, were left to the garbage collector.
         writer (try (BranchIndexWriter/createOver dir branch analyzer)
                     (catch Throwable t
                       (try (.close ^java.io.Closeable dir) (catch Throwable _))
                       (throw t)))]
     (tune! writer max-merged-segment-mb ram-buffer-mb)
     (->ScriptumWriter writer metadata-index
                       {:store store :cache cache :directory dir :store-id store-id
                        :pending-parents pending-parents
                        ;; Kept so `fork` can reproduce them. Lucene's config is
                        ;; per-writer and a fork builds a fresh one, so anything
                        ;; not carried here silently reverts to Lucene's defaults.
                        :analyzer analyzer
                        :max-merged-segment-mb max-merged-segment-mb
                        :ram-buffer-mb ram-buffer-mb}))))

(defn begin-generation
  "Begin a private, writable generation derived from `base-address`.

  Unlike `open-store-index`, this creates no branch, branch-registry entry or
  mutable Scriptum ref. A successful `seal-generation!` writes immutable blobs
  and a snapshot and returns its content address. The caller publishes that
  address through its own root and then calls `release-generation!`.

  A GC guard is held for the complete lifecycle, including the interval after
  sealing and before external publication. `base-address` itself must already
  be rooted while this call begins; for an embedded secondary that is normally
  the currently published database root.

  Options are the tuning options of `open-store-index`, plus:
    :workspace-id - unique local cache/lock identity (default random UUID)
    :logical-name - commit metadata name (default \"detached\")
    :store-id     - shared konserve GC identity (defaults from store)."
  ([store cache base-address]
   (begin-generation store cache base-address {}))
  ([store ^String cache base-address
    {:keys [analyzer store-id workspace-id logical-name
            max-merged-segment-mb ram-buffer-mb]
     :as opts}]
   (let [live-store-id (sk/store-id-for store)
         _ (when (and store-id live-store-id (not= store-id live-store-id))
             (throw (ex-info
                     "scriptum: detached generation store id differs from its live Konserve identity"
                     {:type :scriptum/generation-store-id-mismatch
                      :configured store-id
                      :actual live-store-id})))
         store-id (or live-store-id store-id)
         _ (when-not store-id
             (throw (ex-info
                     "scriptum: a detached generation requires a konserve store id"
                     {:store-type (type store)})))
         analyzer (or analyzer (StandardAnalyzer.))
         workspace (str (or workspace-id (random-uuid)))
         token (guard/writing! store-id)
         guard-token (atom token)
         lifecycle (atom {:status :open :released? false})
         publication-hold-transferred? (atom false)
         workspace-cleaned? (atom false)]
     (try
       (let [{:keys [directory state pending-parents]}
             (sk/detached-directory store cache workspace base-address
                                    (cond-> {:store-id store-id}
                                      (:pending-parents opts)
                                      (assoc :pending-parents (:pending-parents opts))))
             writer (try (BranchIndexWriter/createDetachedOver
                          directory (str (or logical-name "detached")) analyzer)
                         (catch Throwable failure
                           (try (.close ^java.io.Closeable directory) (catch Throwable _))
                           (throw failure)))
             _ (try
                 (tune! writer max-merged-segment-mb ram-buffer-mb)
                 (catch Throwable failure
                   (try (.rollback ^BranchIndexWriter writer) (catch Throwable _))
                   (throw failure)))]
         (->ScriptumWriter
          writer nil
          {:mode :generation
           :store store
           :cache cache
           :workspace workspace
           :directory directory
           :state state
           :store-id store-id
           :pending-parents pending-parents
           :guard-token guard-token
           :publication-hold-transferred? publication-hold-transferred?
           :lifecycle lifecycle
           :workspace-cleaned? workspace-cleaned?
           :analyzer analyzer
           :max-merged-segment-mb max-merged-segment-mb
           :ram-buffer-mb ram-buffer-mb}))
       (catch Throwable failure
         (try
           (sk/cleanup-detached-workspace! cache workspace)
           (finally
             (when-let [held @guard-token]
               (guard/done! store-id held)
               (reset! guard-token nil))))
         (throw failure))))))

(defn snapshot-address
  "The immutable address of this branch's current index state, or nil.

  THE VALUE A CALLER HOLDS TO COME BACK TO THIS EXACT STATE. A branch name is a
  mutable cell and says nothing about which commit it is on; this is content-
  addressed and cannot change under the holder. It is what a secondary-index
  key-map should carry — datahike's already carries `:commit-id` for proximum
  and `:dataset-commit-id` for stratum, and scriptum was the outlier naming a
  branch.

  It is also a merkle root over the whole history — `ContentHash/hashMap` over
  the file map AND the parents, whose values are themselves content hashes of
  segments — so it doubles as a content hash without `:crypto-hash?` being on.

  Reflects the last COMMIT, since the branch pointer moves at commit time —
  buffered writes are not in it. Store-backed indices only; nil otherwise."
  [sw]
  (when (store-backed? sw)
    (let [{:keys [mode state store]} (:backing sw)]
      (if (= :generation mode)
        (:pointer @state)
        (sk/branch-snapshot store (.getBranchName (->writer sw)))))))

(defn mark-generation
  "The exact konserve keys required to open immutable generation `address`.

  Intended for an embedding collector that unions marks from all of its roots."
  [store address]
  (sk/mark-snapshot store address))

(defn verify-generation
  "Recompute an immutable generation's snapshot and blob addresses.

  This is the branch-free audit entry point for embedded indices. See
  `scriptum.konserve/verify-snapshot` for the structured result."
  [store address]
  (sk/verify-snapshot store address))

(defn open-store-index-at
  "Open `branch` as a WRITABLE index at the state named by `address`.

  Points the branch at `address` and opens it — the restore half of
  `snapshot-address`. Without it a holder could read a snapshot
  (`scriptum.konserve/snapshot-directory`) but never write from one, so
  restoring a secondary index to a specific state was impossible and opening the
  branch silently gave whatever it had moved on to instead.

  THIS MOVES THE BRANCH. Whatever it named before becomes unreachable and
  collectable; hold that address yourself if you still want it. Do not call it
  on a branch another writer has open — see
  `scriptum.konserve/point-branch-at!`.

  Takes the same options as `open-store-index`."
  ([store cache branch address] (open-store-index-at store cache branch address {}))
  ([store ^String cache ^String branch address opts]
   (sk/point-branch-at! store branch address)
   (open-store-index store cache branch opts)))

(defn retain!
  "Drop old commit points from a store-backed index, bounding its growth.

  THE THING THAT MAKES A STORE-BACKED INDEX FINITE. Nothing else prunes it:
  every commit point is kept, so the branch's file map is cumulative — 30
  commits of 30 documents were measured naming 130 files, 30 of them commit
  points — and all of it is legitimately reachable, so `scriptum.konserve/gc!`
  correctly reclaims nothing. Dropping a commit point removes its files from the
  manifest, and the collector can then take the blobs no other branch names.

  Two ways to say what goes, because two callers ask different questions:

    :before     — an Instant; drop commit points committed before it. This is
                  yggdrasil's `:remove-before`, and the timestamp compared is
                  the real commit time from user-data.
    :commit-ids — drop exactly these `snapshot-id`s. yggdrasil's coordinator
                  computes reachability itself, from every system's `gc-roots`
                  and the commit graph, and hands each adapter its own
                  candidates; a cutoff cannot express that, since an unreachable
                  commit may be newer than a reachable one elsewhere.

  Issues a commit WHEN IT WILL ACTUALLY DROP SOMETHING, because `onCommit` is
  the only place Lucene lets a deletion policy act — and because committing is
  not free here, since the commit itself becomes a commit point. A sweep that
  matches nothing returns 0 without touching the index; doing otherwise made
  the collector grow the index on every cycle under yggdrasil, whose candidates
  come from a registry that never names scriptum's own bookkeeping commits.

  THE BRANCH HEAD IS NEVER DROPPED, whatever the cutoff says, so a caller who
  passes `:before (now)` does not lose the commit `gc-roots` just reported.

  THE SHRINK IS PUBLISHED AT THE NEXT COMMIT, not this one: Lucene removes a
  dropped commit point's files during the checkpoint that follows the flip, so
  the manifest for the retain commit is already written by then. `retain!`
  reports what it dropped; the manifest reflects it once you commit again.

  IT ALSO COMMITS WHATEVER IS BUFFERED, because `IndexWriter.commit` cannot do
  otherwise. Collection should not be what makes a caller's in-flight writes
  durable — commit first if that distinction matters to you.

  READING A DROPPED COMMIT BY GENERATION STOPS WORKING — that is the trade. Its
  state is still reachable by snapshot address, which is what
  `scriptum.konserve/snapshot-directory` opens and what yggdrasil's `as-of`
  maps onto.

  HOLDING AN ADDRESS PINS NOTHING. `snapshot-address` hands you a value; it
  registers no claim on it, and once no branch names that state `gc!` collects
  it. To keep one you must pass it as `extra-snapshots` on EVERY collection —
  to `scriptum.konserve/gc!` for the store and to `gc-cache!` for the local
  cache, which take it separately.

  Returns the number of commit points dropped, or nil for a directory-backed
  index, which must use `gc!` — there a commit point holds real files another
  branch may share."
  [sw {:keys [before commit-ids]}]
  (when (store-backed? sw)
    (.retain (->writer sw) before (when commit-ids (set (map str commit-ids))))))

(defn warm!
  "Materialize this branch's segments into the local cache, in parallel.

  FOR A COLD MACHINE — a fresh container, a thawed Lambda, a cache that was
  wiped. The store has everything and this machine has nothing, and Lucene will
  otherwise fetch one file per round trip in sequence, because
  `StandardDirectoryReader` opens segment readers serially. Measured on a
  35-segment index at 60 ms latency: 2.2 s lazily against 275 ms warmed.

  Explicit rather than automatic: materialization is lazy by design, since a
  selective query should not pay for segments it never reads. Warming is worth
  it when you know the machine is cold and about to serve.

  Options: `:only` (a predicate on the Lucene filename) and `:budget` (max
  files materialized, a hard ceiling in manifest order). Returns the
  ecosystem's warm-report envelope — {:fetched :ms :budget-left
  :budget-exhausted?}, `:fetched` in FILES — so warming scriptum next to
  datahike's and stratum's trees reads one shape. Store-backed indices only;
  nil otherwise."
  ([sw] (warm! sw {}))
  ([sw opts]
   (when (store-backed? sw)
     (let [{:keys [store cache]} (:backing sw)]
       (sk/warm! store cache (.getBranchName (->writer sw)) opts)))))

(defn branches
  "Every branch of a store-backed index, from its manifests."
  [sw]
  (if (store-backed? sw)
    (sk/branches (:store (:backing sw)))
    (throw (ex-info "scriptum: branches is for store-backed indices; use discover-branches for a path"
                    {:writer sw}))))

(defn discover-branches
  "Discover all branch names at the given path.

  Returns a set of branch name strings."
  [^String path]
  (BranchIndexWriter/discoverBranches (->path path)))

;; --- Nested Documents ---
;;
;; ES-style `nested` objects, as Lucene block joins. A block is a root's child
;; documents followed by the root, written in ONE `addDocuments` call so that it
;; is contiguous: a block join finds a child's root as the next root after it.
;; Children carry `nested-path-field` and roots never do, so a document WITHOUT
;; it is a root — which makes every index written before nested existed valid
;; as it stands.
;;
;; A nested object may hold nested objects of its own. Its path then names
;; every level above it, one field name per level ("comments.replies"), and the
;; block is the root's tree in POST-ORDER: each object right after its own
;; children, the root last. That order is what lets a block join over the
;; documents on any one path find, for a document below it, its own ancestor
;; on that path; NestedQuery spells out why.
;;
;; THE HAZARD IS A ROOT DELETED WITHOUT ITS CHILDREN. Until a merge, a nested
;; query still returns the deleted root through its live children; after one
;; they silently join the NEXT root's block, and `CheckJoinIndex` passes the
;; result. Every write path below therefore treats a root and its children as
;; one unit, and the block-building ones refuse a block that does not end in
;; its root.
;;
;; So a delete or update has two forms. On a branch that has never held a child
;; it is the plain term write it always was, because a buffered term delete
;; costs less than the query delete that takes a block whole; everywhere else it
;; goes through `block-delete-query`. BranchIndexWriter's `mayHoldNested` latch
;; picks, and `writeFlatOrNested` makes the pick atomic with the write: checked
;; separately, a nested block for the same root landing in between was split by
;; the term delete that followed.

(def ^String nested-path-field
  "The field every nested child carries, holding its path (\"comments\", or
  \"comments.replies\" one level down). Roots never carry it."
  BranchIndexWriter/NESTED_PATH_FIELD)

(def ^Query roots-query
  "Matches every document that is not a nested child, i.e. every root.

  The SAME INSTANCE as `NestedQuery/rootsQuery`, so the root filter `search`
  adds and the one a nested query joins to are one object. A PrefixQuery on the
  empty prefix tests that `nested-path-field` exists: `FieldExistsQuery`
  cannot, since it reads doc values or norms, a StringField has neither, and
  it throws."
  (NestedQuery/rootsQuery))

(def ^BitSetProducer roots-bitset
  "The parents filter of every root-level block join here,
  `NestedQuery/rootsFilter`. `NestedQuery/parentFilter` is the filter for the
  documents on one path.

  CACHED PER SEGMENT, NOT PER READER. Lucene's `QueryBitSetProducer` caches per
  segment core, and every fork, store snapshot and newly opened reader has
  cores of its own over the same segments, so each paid for the same bitset on
  its first nested query: 7-11 ms and 275 KB per fork over 2.2M documents.
  These filters key a segment's bitsets by its id instead, and every reader of
  the segment shares them until the last one closes; NestedQuery's `BITSETS`
  says why that is sound."
  (NestedQuery/rootsFilter))

(defn- block-delete-query
  "What a delete matching `q` must become on an index holding nested documents.

  Matches only ROOTS, and each root takes its children with it. That is ES's
  rule — a single nested object cannot be deleted, only its root reindexed —
  and the only one that cannot orphan children. So a `q` that only children
  can satisfy deletes nothing. A root's children here are every document
  between the previous root and it, so nested objects at every level go too."
  ^Query [^Query q]
  (let [roots (-> (BooleanQuery$Builder.)
                  (.add q BooleanClause$Occur/FILTER)
                  (.add roots-query BooleanClause$Occur/FILTER)
                  (.build))]
    (-> (BooleanQuery$Builder.)
        (.add roots BooleanClause$Occur/SHOULD)
        (.add (ToChildBlockJoinQuery. roots roots-bitset) BooleanClause$Occur/SHOULD)
        (.build))))

;; --- Document Operations ---

(defn- child-doc?
  "Whether `doc`, an iterable of IndexableField, carries `nested-path-field`."
  [^Iterable doc]
  (let [it (.iterator doc)]
    (loop []
      (cond
        (not (.hasNext it)) false
        (= nested-path-field (.name ^IndexableField (.next it))) true
        :else (recur)))))

(defn add-document
  "Add a pre-built Lucene document or other iterable of IndexableField values.

   This is the allocation-conscious integration path for callers with a fixed
   schema. `add-doc` remains the convenient data-driven map API. Keeping this
   operation here avoids exposing BranchIndexWriter as part of an adapter's
   mutation protocol.

   A nested child is refused: written alone it has no root after it, so it
   would join whichever root is written next. Use `add-block`."
  [sw doc]
  (when (child-doc? doc)
    (throw (ex-info (str "scriptum: a document carrying " nested-path-field
                         " is a nested child; add it in a block with its root, via add-block")
                    {:field nested-path-field})))
  (.addDocument ^BranchIndexWriter (->writer sw) doc))

(defn- string-field-type?
  "Whether `t` indexes a value as StringField does, stored or not.

  THE ONE SCHEMA `nested-path-field` MAY HAVE. Lucene fixes a field's schema
  the first time the field is written and refuses any other afterwards, so a
  path held in a TextField, a KeywordField or a custom type would make every
  later `add-doc` with `:nested` on the branch, and on its forks, throw. A
  stored-only one is not indexed at all, so its child reads as a root, and a
  TextField lowercases the path, so `nested-query` on \"Comments\" misses it."
  [^IndexableFieldType t]
  (let [^IndexableFieldType s StringField/TYPE_NOT_STORED]
    (and (= (.indexOptions s) (.indexOptions t))
         (= (.tokenized s) (.tokenized t))
         (= (.omitNorms s) (.omitNorms t))
         (= (.storeTermVectors s) (.storeTermVectors t))
         (= (.docValuesType s) (.docValuesType t))
         (= (.docValuesSkipIndexType s) (.docValuesSkipIndexType t))
         (= (.pointDimensionCount s) (.pointDimensionCount t))
         (= (.vectorDimension s) (.vectorDimension t)))))

(defn- nested-path-of
  "`doc`'s `nested-path-field` value: nil for a root, and ::malformed for a
  document carrying the field more than once, without a string value, or as
  anything but a StringField."
  [^Iterable doc]
  (reduce (fn [path ^IndexableField field]
            (cond
              (not= nested-path-field (.name field)) path
              (some? path) (reduced ::malformed)
              (not (string-field-type? (.fieldType field))) (reduced ::malformed)
              :else (or (.stringValue field) ::malformed)))
          nil
          doc))

(defn- path-line
  "The paths above `path`, nearest first, ending in nil for the root:
  \"a.b.c\" gives [\"a.b\" \"a\" nil]."
  [^String path]
  (loop [^String p path
         line []]
    (let [i (.lastIndexOf p ".")]
      (if (pos? i)
        (let [up (subs p 0 i)]
          (recur up (conj line up)))
        (conj line nil)))))

(defn- misplaced-child
  "The index of the first child in `paths` that a block join would give the
  wrong parent, or nil when there is none.

  `paths` is a block's `nested-path-field` values in document order, nil for a
  root. A block join over the documents on path P takes, for a document below
  P, the first P document after it. For that to be the child's own ancestor at
  every level at once, its parent must be the FIRST document after it on its
  line of ancestors. A grandparent's-path document coming first makes the
  joins at the two levels disagree about whose child it is, and with no parent
  before the root, the parent found is in another root's block. Post-order,
  each object right after its own children, is the order `add-doc` writes,
  and satisfies this."
  [paths]
  (loop [i (dec (count paths))
         next-at {}]
    (when-not (neg? i)
      (let [path (nth paths i)]
        (if (and path
                 (let [[parent & above] (path-line path)
                       at (get next-at parent)]
                   (or (nil? at)
                       (some #(when-let [sooner (get next-at %)] (< sooner at)) above))))
          i
          (recur (dec i) (assoc next-at path i)))))))

(defn add-block
  "Add a pre-built block of Lucene documents: children first, root LAST.

  The typed counterpart of `add-document` for nested documents. The block goes
  in ONE `addDocuments` call, so it is contiguous and atomic. Every child
  carries `nested-path-field` once, as a StringField (stored or not) holding
  its path, and the root, last, does not. A child with children of its own
  comes right after them, so the block is its root's tree in post-order, as
  `add-doc` writes it: `[reply reply comment reply comment root]`, the
  replies on \"comments.replies\" and the comments on \"comments\".

  ANY OTHER SHAPE IS REFUSED BEFORE ANYTHING IS WRITTEN, because Lucene would
  accept it and nothing would report it. A child missing the field is a root to
  every query and delete: the children before it become ITS children, and it
  turns up in results as a root of its own. Children with no root after them
  join the next root written, whoever's that is. A child whose parent does not
  follow it, before any other of its ancestors' documents, joins some other
  object's parent: a reply written after its comment belongs to the NEXT
  comment, in this block or a later one. A path in anything but a StringField
  is refused too: stored only, it is not indexed and its child is a root;
  indexed any other way, it fixes the field's schema so that every later
  nested write on the branch throws.

  Name a child's fields under its path, `<path>.<name>`, as `add-doc` does; a
  nested sort reads only fields named so."
  [sw docs]
  (let [docs (vec docs)
        paths (mapv nested-path-of docs)]
    (when-not (and (seq docs)
                   (nil? (peek paths))
                   (every? #(and (string? %) (NestedQuery/isValidPath %)) (pop paths)))
      (throw (ex-info (str "scriptum: a block is its children, each carrying "
                           nested-path-field " once, as a StringField holding its path"
                           " (field names joined by \".\"), then one root without it")
                      {:shape (mapv #(if (some? %) :child :root) paths)
                       :paths paths})))
    (when-let [i (misplaced-child paths)]
      (throw (ex-info (str "scriptum: block document " i ", on " (nth paths i)
                           ", is not followed by its parent before any other of its"
                           " ancestors' documents; write each object right after"
                           " its own children")
                      {:index i :paths paths})))
    (.addDocuments ^BranchIndexWriter (->writer sw) ^Iterable docs)))

(defn- add-field!
  "Add the Lucene fields one doc-map entry describes to `doc`, under `fname`.

  THE ONE FIELD BUILDER. `add-doc` and `update-doc` each carried a copy of
  this, and a nested child needs the same spec syntax under a prefixed name —
  the alternative was a third."
  [^Document doc ^String fname value-or-opts]
  (let [opts (if (map? value-or-opts) value-or-opts {:value value-or-opts})
        {:keys [value stored? store? type similarity]} opts
        store? (cond
                 (contains? opts :stored?) stored?
                 (contains? opts :store?) store?
                 :else true)
        store (if store? Field$Store/YES Field$Store/NO)

        ;; Auto-detect type from value (only if type not explicitly provided)
        [detected-type value']
        (if (contains? opts :type)
          [type value]
          (cond
            (instance? java.time.Instant value) [:long (.toEpochMilli ^Instant value)]
            (instance? java.util.Date value) [:long (.getTime ^java.util.Date value)]
            (and (class value) (= (.getName (class value)) "[F")) [:vector value]
            :else [:text value]))

        final-type detected-type

        ;; Handle multi-valued fields (vector of values)
        values (if (and (vector? value') (not= final-type :vector))
                 value'
                 [value'])]

    (doseq [v values]
      (case final-type
        :text
        (.add doc (TextField. fname (str v) store))

        :string
        (.add doc (StringField. fname (str v) store))

        :int
        (.add doc (IntField. fname (int v) store))

        :long
        (.add doc (LongField. fname (long v) store))

        :float
        (.add doc (FloatField. fname (float v) store))

        :double
        (.add doc (DoubleField. fname (double v) store))

        :stored-only
        (.add doc (StoredField. fname
                                (cond
                                  (string? v) v
                                  (int? v) (int v)
                                  (instance? Long v) (long v)
                                  (instance? Float v) (float v)
                                  (instance? Double v) (double v)
                                  (bytes? v) v
                                  :else (str v))))

        :vector
        (let [sim (case (or similarity :euclidean)
                    :euclidean VectorSimilarityFunction/EUCLIDEAN
                    :cosine VectorSimilarityFunction/COSINE
                    :dot-product VectorSimilarityFunction/DOT_PRODUCT
                    :max-inner-product VectorSimilarityFunction/MAXIMUM_INNER_PRODUCT)]
          (.add doc (KnnFloatVectorField. fname ^floats v sim)))))))

(defn- nested-spec? [value-or-opts]
  (and (map? value-or-opts) (= :nested (:type value-or-opts))))

(defn- ->document
  "The Document for `doc-map`'s own fields, each name prefixed by `prefix` when
  one is given. `:nested` entries are skipped; they become separate documents.

  `nested-path-field` is refused as a field name: on a root it would make the
  root a child, attached with its own children to the next root written."
  ^Document [prefix doc-map]
  (let [doc (Document.)]
    (doseq [[field-name value-or-opts] doc-map
            :when (not (nested-spec? value-or-opts))
            :let [fname (cond->> (name field-name) prefix (str prefix))]]
      (when (= nested-path-field fname)
        (throw (ex-info (str "scriptum: " nested-path-field " is reserved for nested children")
                        {:field fname})))
      (add-field! doc fname value-or-opts))
    doc))

(defn- nested-field-path
  "The path of the `:nested` field `field-name` of an object on `prefix`, or
  of a root when `prefix` is nil.

  ONE NAME, ONE LEVEL, so a `:nested` field name may not contain a dot. A path
  segment IS a nesting level: :comments.replies on a root would claim a
  comments level that has no documents, and a nested query through it would
  join those children to the next \"comments\" document written — another
  object's, or another root's."
  ^String [prefix field-name]
  (let [fname (name field-name)]
    (when-not (and (NestedQuery/isValidPath fname) (neg? (.indexOf fname ".")))
      (throw (ex-info (str "scriptum: a :nested field name must be non-empty and contain no"
                           " \".\" — each dot-separated segment of a nested path is one"
                           " level, so nest the inner field inside the outer one's objects")
                      {:field fname :under prefix})))
    (if prefix (str prefix "." fname) fname)))

(defn- nested-documents
  "The documents of the `:nested` fields of `doc-map`, an object on `prefix`
  (nil for a root), in POST-ORDER: for each such field in doc-map order, each
  child's own nested documents, then the child. A child is its map's fields
  under `<path>.<name>`, as ES names them (\"comments.replies.author\"), plus
  `nested-path-field`."
  [prefix doc-map]
  (into []
        (mapcat (fn [[field-name value-or-opts]]
                  (when (nested-spec? value-or-opts)
                    (let [path (nested-field-path prefix field-name)
                          children (:value value-or-opts)]
                      (when-not (or (nil? children)
                                    (and (sequential? children) (every? map? children)))
                        (throw (ex-info (str "scriptum: a :nested field's :value must be"
                                             " a vector of maps")
                                        {:path path :value children})))
                      (mapcat (fn [child]
                                (conj (nested-documents path child)
                                      (doto (->document (str path ".") child)
                                        (.add (StringField. ^String nested-path-field path
                                                            Field$Store/NO)))))
                              children)))))
        doc-map))

(defn- ->block
  "The documents `doc-map` is indexed as: its nested objects at every level,
  in post-order, then the root. A single document when there are none.

  Built whole before anything is written, so a refusal anywhere in the tree
  writes nothing."
  [doc-map]
  (conj (nested-documents nil doc-map) (->document nil doc-map)))

(defn add-doc
  "Add a document to the branch.

  doc-map is a map of field-name -> value.
  Options per field: {:value v :type ... :store? bool}

  Types:
    :text        - Analyzed full-text (TextField) - default
    :string      - Exact match (StringField)
    :int         - Integer with range queries + sorting (IntField)
    :long        - Long with range queries + sorting (LongField)
    :float       - Float with range queries + sorting (FloatField)
    :double      - Double with range queries + sorting (DoubleField)
    :stored-only - Store but don't index (StoredField)
    :vector      - KNN float vector search (KnnFloatVectorField)
    :nested      - Vector of child maps, each indexed as its own document
                   (ES `nested`); query them with `nested-query`

  Auto-detection:
    - java.time.Instant → :long (epoch millis)
    - java.util.Date → :long (epoch millis)
    - Vector of values → multi-valued field

  Simple usage:
    (add-doc writer {:subject \"Meeting notes\"
                     :from \"alice@example.com\"
                     :date (Instant/now)})

  Advanced usage:
    (add-doc writer {:subject {:value \"Meeting\" :type :text :store? true}
                     :from {:value \"alice@example.com\" :type :string}
                     :to {:value [\"bob@example.com\" \"charlie@example.com\"] :type :string}
                     :date {:value (Instant/now) :type :long :store? true}
                     :size {:value 42000 :type :int :store? false}
                     :headers {:value \"{...}\" :type :stored-only}
                     :embedding {:value (float-array [...]) :type :vector
                                 :similarity :cosine}})

  Nested objects:
    (add-doc writer {:title \"Post\"
                     :comments {:type :nested
                                :value [{:author {:value \"alice\" :type :string}
                                         :stars {:value 5 :type :int}
                                         :replies {:type :nested
                                                   :value [{:author {:value \"bob\"
                                                                     :type :string}}]}}]}})

  A child map takes the same field specs as a doc-map, `:nested` included, to
  any depth. A child's path joins the `:nested` field names above it with dots
  (\"comments.replies\"), and its fields are named `<path>.<name>`
  (\"comments.replies.author\"), as in ES. So a `:nested` field name may not
  itself contain a dot. The whole tree is written before its root in one
  atomic block, each object right after its own children. A child's stored
  fields come back only as inner hits (`nested-query`'s :inner-hits).

  For fine-grained control, use Lucene classes directly:
    (let [doc (Document.)]
      (.add doc (TextField. \"body\" text Field$Store/NO))
      (.add doc (StoredField. \"body\" text))
      (.addDocument writer doc))"
  [sw doc-map]
  (let [^BranchIndexWriter writer (->writer sw)
        block (->block doc-map)]
    (if (next block)
      (.addDocuments writer ^Iterable block)
      (.addDocument writer ^Iterable (first block)))))

(defn delete-docs
  "Delete documents matching the given term field and value.

  On an index holding nested documents this matches ROOTS only, and deletes
  each with its children; a value that only children carry deletes nothing."
  [sw ^String field ^String value]
  (let [^BranchIndexWriter writer (->writer sw)
        term (Term. field value)]
    (.writeFlatOrNested
     writer
     #(.deleteDocuments writer ^"[Lorg.apache.lucene.index.Term;" (into-array Term [term]))
     #(.deleteDocuments writer ^"[Lorg.apache.lucene.search.Query;"
                        (into-array Query [(block-delete-query (TermQuery. term))])))))

(defn delete-query
  "Delete documents matching a pre-built Lucene query.

   This is the typed counterpart to `delete-docs`: integrations using numeric,
   point, or other non-Term fields can keep their native representation without
   reaching through Scriptum to its BranchIndexWriter.

   On an index holding nested documents only the ROOTS `query` matches are
   deleted, each with its children, as in `delete-docs`."
  [sw ^Query query]
  (let [^BranchIndexWriter writer (->writer sw)
        delete! (fn [^Query q]
                  (.deleteDocuments writer ^"[Lorg.apache.lucene.search.Query;"
                                    (into-array Query [q])))]
    (.writeFlatOrNested writer
                        #(delete! query)
                        #(delete! (block-delete-query query)))))

(defn update-doc
  "Update a document identified by the given term.

  Replaces the document matching (field, value) with the new doc-map.
  doc-map uses the same format as add-doc (supports all field types, multi-valued fields, auto-detection, :nested).

  REPLACES A WHOLE BLOCK. On an index holding nested documents the matched
  root is deleted with all its children and the new block added in the same
  atomic step, so changing one nested object means reindexing its root, as in
  ES. Only roots match: a (field, value) that only children carry replaces
  nothing, and the new block is simply added."
  [sw ^String field ^String value doc-map]
  (let [^BranchIndexWriter writer (->writer sw)
        term (Term. field value)
        block (->block doc-map)
        replace-block #(.updateDocuments writer (block-delete-query (TermQuery. term))
                                         ^Iterable block)]
    (if (next block)
      ;; ALWAYS BLOCK-SAFE, even when these are the branch's first children and
      ;; no document the term matches has any. That held only at the check: the
      ;; write sets the latch and then runs, and another thread's block for the
      ;; same root can land in between, which a term delete would split.
      (replace-block)
      (.writeFlatOrNested writer
                          #(.updateDocument writer term ^Iterable (first block))
                          replace-block))))

;; --- Commit & Sync ---

(defn commit!
  "Commit changes on a branch. Stores timestamp in commit user-data.

  Optional message is stored for history/log purposes.
  Optional metadata is a map of string keys to string values stored in commit user-data.
  Metadata keys must NOT use the \"scriptum.\" prefix (reserved for internal use).

  Returns a map with:
    :generation - the commit generation number
    :commit-id - Lucene's internal commit UUID
    :content-hash - content-addressable merkle root (only when :crypto-hash? enabled)

  When :crypto-hash? is not enabled, returns just the generation number for backward compatibility.

  Example with metadata (for secondary index sync):
    (commit! writer \"Indexed tx\" {\"datahike.tx\" \"536870915\"})"
  ([sw]
   (commit! sw nil))
  ([sw ^String message]
   (commit! sw message nil))
  ([sw ^String message metadata]
   (let [^BranchIndexWriter writer (->writer sw)
         mi (->metadata-index sw)
         gen (.commit writer message
                      (when metadata
                        (java.util.HashMap. ^java.util.Map metadata)))
         commit-id (.getLastCommitId writer)
         content-hash (.getLastContentHash writer)]
     ;; Index metadata in PSS and flush
     (when mi
       (metadata/index! mi (.getBranchName writer) metadata gen)
       (metadata/flush-index! mi))
     (if content-hash
       {:generation gen
        :commit-id commit-id
        :content-hash content-hash}
       gen))))

(defn seal-generation!
  "Seal a detached generation and return its immutable snapshot address.

  The writer is closed, but its GC guard remains held. Publish the address in
  the embedding system's root and then call `release-generation!`. On failure,
  the guard is released and any written-but-unreachable objects are left for
  ordinary content-addressed GC."
  ([sw]
   (seal-generation! sw nil nil))
  ([sw message]
   (seal-generation! sw message nil))
  ([sw message metadata]
   (let [{:keys [lifecycle directory]} (generation-backing sw)]
     (when-not (= :open (:status @lifecycle))
       (throw (ex-info "scriptum: detached generation is not open"
                       {:lifecycle @lifecycle})))
     (try
       (commit! sw message metadata)
       ;; Latest-only deletion runs from Lucene's post-commit policy callback.
       ;; It removes the superseded segments_N after the commit's first metadata
       ;; sync. Lucene has no reason to sync again after its deletion policy
       ;; returns, so explicitly publish the deletion-only file map before the
       ;; Directory is closed. The detached outer guard covers both immutable
       ;; snapshots, and only this final address escapes to the embedder.
       (.syncMetaData ^Directory directory)
       (.close ^BranchIndexWriter (->writer sw))
       (let [address (snapshot-address sw)]
         (when-not address
           (throw (ex-info "scriptum: detached generation sealed without an address" {})))
         (cleanup-generation-workspace! sw)
         (reset! lifecycle {:status :sealed
                            :address address
                            :released? false})
         address)
       (catch Throwable failure
         (try (.rollback ^BranchIndexWriter (->writer sw)) (catch Throwable _))
         (try
           (cleanup-generation-workspace! sw)
           (finally
             (release-generation-guard! sw)))
         (reset! lifecycle {:status :failed
                            :failure failure
                            :released? true})
         (throw failure))))))

(defn release-generation!
  "Release a sealed generation's GC guard after an external root names it.

  Idempotent. This does not move or delete any Scriptum ref; the immutable
  generation remains live exactly while the embedding root marks its address."
  [sw]
  (let [{:keys [lifecycle publication-hold-transferred?]}
        (generation-backing sw)
        guard-token (:guard-token (generation-backing sw))]
    (locking guard-token
      (let [{:keys [status released?]} @lifecycle]
        (when @publication-hold-transferred?
          (throw (ex-info "scriptum: generation publication hold belongs to another owner"
                          {:type :scriptum/generation-publication-hold-transferred
                           :address (:address @lifecycle)})))
        (when-not (or (= :sealed status) released?)
          (throw (ex-info "scriptum: only a sealed generation can be released"
                          {:lifecycle @lifecycle})))
        (when-not released?
          (release-generation-guard! sw))
        (cleanup-generation-workspace! sw)
        nil))))

(defn abort-generation!
  "Discard an open detached writer and release its GC guard.

  Already sealed generations cannot be unwritten; aborting one merely releases
  its guard so the unreachable snapshot can be collected. Idempotent."
  [sw]
  (let [{:keys [lifecycle publication-hold-transferred?]}
        (generation-backing sw)
        guard-token (:guard-token (generation-backing sw))]
    (locking guard-token
      (let [{:keys [status released?]} @lifecycle]
        (when @publication-hold-transferred?
          (throw (ex-info "scriptum: generation publication hold belongs to another owner"
                          {:type :scriptum/generation-publication-hold-transferred
                           :address (:address @lifecycle)})))
        (when-not released?
          (try
            (when (= :open status)
              (.rollback ^BranchIndexWriter (->writer sw))
              (swap! lifecycle assoc :status :aborted))
            (finally
              (try
                (cleanup-generation-workspace! sw)
                (finally
                  ;; A rollback failure must not pin every future collection at this
                  ;; generation's start time. Its objects are unreachable garbage.
                  (release-generation-guard! sw))))))
        nil))))

(defn take-generation-publication-hold!
  "Detach a sealed generation's lightweight GC hold from its closed writer.

   Carry this value until the embedding owner publishes the snapshot address.
   It retains no Lucene writer, Directory, reader, or local cache. Complete it
   with `root-generation-publication!` after publication or
   `abort-generation-publication!` after a definitive abort. An ambiguous
   publication must retain the hold."
  [sw]
  (let [{:keys [store-id guard-token lifecycle
                publication-hold-transferred?]}
        (generation-backing sw)]
    (locking guard-token
      (let [{:keys [status address released?]} @lifecycle]
        (when-not (and (= :sealed status) (not released?))
          (throw (ex-info "scriptum: only a live sealed generation can transfer its publication hold"
                          {:type :scriptum/invalid-generation-publication-hold
                           :lifecycle @lifecycle})))
        (when-not (compare-and-set! publication-hold-transferred? false true)
          (throw (ex-info "scriptum: generation publication hold was already transferred"
                          {:type :scriptum/generation-publication-hold-transferred
                           :address address})))
        (let [token @guard-token]
          (when-not token
            (throw (ex-info "scriptum: sealed generation has no publication guard"
                            {:type :scriptum/missing-generation-publication-guard
                             :address address})))
          (reset! guard-token nil)
          (->GenerationPublicationHold store-id token address
                                       (atom false) (atom nil)))))))

(defn- complete-generation-publication!
  [^GenerationPublicationHold hold completion]
  (locking hold
    (when-not @(:completed? hold)
      (guard/done! (:store-id hold) (:guard-token hold))
      (reset! (:outcome hold) completion)
      (reset! (:completed? hold) true)))
  hold)

(defn root-generation-publication!
  "Complete a transferred hold after the owner root durably names its address."
  [hold]
  (complete-generation-publication! hold :committed))

(defn abort-generation-publication!
  "Complete a transferred hold after publication is definitively aborted."
  [hold]
  (complete-generation-publication! hold :aborted))

(defn verify-commit
  "Verify the cryptographic integrity of a commit by recomputing its merkle hash.

  Requires that the index was created with :crypto-hash? true.

  Options:
    :generation - commit generation to verify (default: -1 for current HEAD)

  Returns a map with:
    :valid? - boolean indicating if verification passed
    :commit-id - the commit UUID that was verified
    :errors - vector of error messages (empty if valid)

  Example:
    (verify-commit writer)                    ; verify current commit
    (verify-commit writer {:generation 5})    ; verify specific generation"
  ([sw]
   (verify-commit sw {}))
  ([sw {:keys [generation] :or {generation -1}}]
   (let [^BranchIndexWriter writer (->writer sw)
         result (.verifyCommit writer (long generation))]
     {:valid? (.get result "valid")
      :commit-id (.get result "commitId")
      :errors (vec (.get result "errors"))})))

(defn flush!
  "Flush pending changes without committing (no durability, but NRT visible)."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.flush writer)))

;; --- Query Builders ---

(defn term-query
  "Build an analyzer-free exact query for one indexed term.

  This is the query counterpart of a `:string` (`StringField`) value: the term
  is used exactly as supplied, with no tokenization, stemming, case folding or
  stop-word removal. It is therefore suitable for already-normalized tokens
  such as PostgreSQL lexemes. It is not a shortcut for querying `:text`
  (`TextField`) values; callers of analyzed fields should use `text-query`.

  The query is constant-score deliberately. Scriptum still exposes Lucene's
  score in search results and candidate continuations, because `searchAfter`
  needs the complete sort cursor, but that score has no semantic meaning here:
  it is neither PostgreSQL text-search rank nor evidence of a better match."
  [field term]
  (ConstantScoreQuery.
   (TermQuery. (Term. (name field) (str term)))))

(defn terms-query
  "Build an analyzer-free exact query matching any value in `values`.

  This is the set counterpart of `term-query`, intended for `:string`
  (`StringField`) values. Lucene builds one automaton-backed query rather than
  one Boolean clause per value, so this also avoids `BooleanQuery`'s clause
  limit. It is useful for intersecting a full-text candidate scan with a set of
  externally selected document identities before collection. Empty input is a
  valid query matching no documents. Like `term-query`, the result is constant
  score; application-visible ranking remains the caller's responsibility."
  [field values]
  (TermInSetQuery.
   (name field)
   (mapv #(BytesRef. (str %)) values)))

(defn prefix-query
  "Build an analyzer-free prefix query over indexed terms.

  Like `term-query`, this is intended for `:string` (`StringField`) values and
  already-normalized tokens. `prefix` is matched byte-for-byte at the start of
  each complete indexed term; no analyzer runs and case is preserved. A
  multi-valued StringField document is returned once when one or more of its
  values match.

  The constant Lucene score is intentionally non-semantic. It exists in
  candidate pages only as part of the immutable `searchAfter` cursor; callers
  implementing PostgreSQL ranking must compute that rank themselves."
  [field prefix]
  (ConstantScoreQuery.
   (PrefixQuery. (Term. (name field) (str prefix)))))

(defn text-query
  "Parse a text query string against a single field using the given analyzer.

  Uses Lucene's QueryParser to handle operators (+, -, AND, OR, NOT),
  phrases (\"quoted text\"), wildcards (*), and fuzzy matching (~).

  Args:
    field    - field name to search (string or keyword)
    text     - query string
    analyzer - Lucene Analyzer (optional, defaults to StandardAnalyzer)"
  ([field text]
   (text-query field text (StandardAnalyzer.)))
  ([field text ^Analyzer analyzer]
   (.parse (QueryParser. (name field) analyzer) text)))

(defn multi-field-query
  "Parse a text query string across multiple fields.

  Each token is searched across all given fields with SHOULD semantics
  (match in any field counts).

  Args:
    fields   - seq of field names (strings or keywords)
    text     - query string
    analyzer - Lucene Analyzer (optional, defaults to StandardAnalyzer)

  Example:
    (multi-field-query [\"title\" \"content\"] \"clojure reactive\")
    ;; Matches docs where title OR content contains 'clojure reactive'"
  ([fields text]
   (multi-field-query fields text (StandardAnalyzer.)))
  ([fields text ^Analyzer analyzer]
   (let [field-arr  (into-array String (map name fields))
         occurs-arr (into-array BooleanClause$Occur
                                (repeat (count fields) BooleanClause$Occur/SHOULD))]
     (MultiFieldQueryParser/parse text field-arr occurs-arr analyzer))))

(defn- clause->query
  "A Lucene Query, or the `{:term [field value]}` shorthand for one."
  ^Query [q]
  (cond
    (instance? org.apache.lucene.search.Query q) q
    (map? q) (let [[field value] (:term q)]
               (TermQuery. (Term. (name field) (str value))))
    :else (throw (ex-info "Unknown query type" {:query q}))))

(defn bool-query
  "Build a BooleanQuery from clause specs.

  Each clause is a vector of [query occur] where occur is one of:
    :must, :should, :must-not, :filter

  Example:
    (bool-query [[(text-query \"title\" \"clojure\") :should]
                 [(text-query \"content\" \"clojure\") :should]
                 [{:term [:source \"youtube\"]} :filter]])"
  [clauses]
  (let [builder (BooleanQuery$Builder.)]
    (doseq [[q occur] clauses]
      (let [lucene-q (clause->query q)
            lucene-occur (case occur
                           :must     BooleanClause$Occur/MUST
                           :should   BooleanClause$Occur/SHOULD
                           :must-not BooleanClause$Occur/MUST_NOT
                           :filter   BooleanClause$Occur/FILTER)]
        (.add builder lucene-q lucene-occur)))
    (.build builder)))

;; --- Inner Hits ---
;;
;; ES's `inner_hits`: which children of each hit matched. A nested query
;; carries the request as data, NestedQuery's `innerHits`, which binding keeps
;; and equality compares but matching ignores. `search` reads the requests back
;; out of the query it was given (NestedQuery/innerHitsOf) and, under each hit,
;; runs one ParentChildrenBlockJoinQuery per request: the block join narrowed to
;; the children of ONE parent document, scored as the child query alone.

(def ^:private default-inner-hits-size
  "ES's default inner_hits size."
  3)

(defn- inner-hits-options
  "The inner-hits request `spec` of a nested query on `path`, as the map the
  NestedQuery carries: {:name :size}, and :fields when any are named.

  `spec` is true for the defaults, or a map of :name (default `path`, as in
  ES), :size (default 3, as in ES) and :fields (the stored fields to return,
  default all). NORMALIZED, because the map is part of the query's equality:
  true and {:size 3} are one request, :size is a long and :fields a set of
  names. Anything else is refused, since a misspelled key would otherwise be
  dropped without a word."
  [^String path spec]
  (when-not (or (true? spec) (map? spec))
    (throw (ex-info "scriptum: :inner-hits is true or a map of :name, :size and :fields"
                    {:path path :inner-hits spec})))
  (let [opts (if (map? spec) spec {})
        unknown (remove #{:name :size :fields} (keys opts))
        n (or (:name opts) path)
        size (or (:size opts) default-inner-hits-size)
        fields (:fields opts)]
    (when (seq unknown)
      (throw (ex-info "scriptum: :inner-hits takes only :name, :size and :fields"
                      {:path path :unknown (vec unknown)})))
    (when-not (and (or (string? n) (keyword? n)) (seq (name n)))
      (throw (ex-info "scriptum: an :inner-hits :name is a non-empty string or keyword"
                      {:path path :name n})))
    (when-not (and (integer? size) (<= 0 size Integer/MAX_VALUE))
      (throw (ex-info "scriptum: an :inner-hits :size is a non-negative integer"
                      {:path path :size size})))
    (when-not (or (nil? fields)
                  (and (coll? fields) (not (map? fields))
                       (every? #(or (string? %) (keyword? %)) fields)))
      (throw (ex-info "scriptum: :inner-hits :fields is a collection of field names"
                      {:path path :fields fields})))
    (cond-> {:name (name n) :size (long size)}
      (seq fields) (assoc :fields (into #{} (map name) fields)))))

(defn- inner-hits-requests
  "The inner hits `query` requests, one map per request at its top level:
  the request's options, its :path, its :query (what its hits match under the
  enclosing hit; see NestedQuery$InnerHitsNode) and its :children, the
  requests whose hits nest under its hits. nil for a query that is not a
  Lucene Query, since only a NestedQuery requests inner hits.

  TWO REQUESTS OF ONE NAME IN ONE LEVEL ARE REFUSED, as in ES: each level is a
  map from name to hits, where one would silently replace the other."
  [query]
  (when (instance? Query query)
    (letfn [(level [nodes]
              (let [requests (mapv request nodes)]
                (when-let [dup (some (fn [[n c]] (when (> c 1) n))
                                     (frequencies (map :name requests)))]
                  (throw (ex-info (str "scriptum: two inner-hits requests are named \"" dup
                                       "\" in one level; give one a distinct :name")
                                  {:name dup :paths (mapv :path requests)})))
                requests))
            (request [^NestedQuery$InnerHitsNode node]
              (let [nested (.getQuery node)
                    path (.getPath nested)]
                (assoc (inner-hits-options path (.getInnerHits nested))
                       :path path
                       :query (.getHitsQuery node)
                       :children (level (.getChildren node)))))]
      (level (NestedQuery/innerHitsOf query)))))

(defn nested-query
  "Match the documents that have a child under `path` matching `child-query` —
  ES's `nested` query. At top level those are roots.

  `child-query` is a Lucene Query or `{:term [field value]}`, over the
  children's fully qualified field names (\"comments.author\"). Because every
  condition in it must hold for ONE child, a bool of two conditions finds a
  root only when a single child satisfies both — the cross-object false
  positive a flattened field cannot avoid.

  `path` is a nested field's path, its levels joined by dots: \"comments\", or
  \"comments.replies\" (also :comments.replies) for the :replies objects inside
  each comment.

  NESTING. As in ES, a nested query inside another one's `child-query` joins to
  THAT query's objects, and a top-level one joins to roots. So

    (nested-query :comments
                  (bool-query [[{:term [:comments.author \"alice\"]} :filter]
                               [(nested-query :comments.replies
                                              {:term [:comments.replies.author \"bob\"]})
                                :filter]]))

  finds posts with a comment by alice that has a reply by bob, while a
  top-level nested query on \"comments.replies\" finds posts with a reply by bob
  under any comment. The inner path may skip levels (\"a.b.c\" inside \"a\").
  It must be under the enclosing path, and the inner query must sit in the
  enclosing one's child query only through bool, boost, constant-score or
  dis-max queries, which are rebuilt around the rebound inner query. Found
  through any other query, it throws IllegalArgumentException rather than join
  it to the wrong level. Binding finds it through Query.visit, so a query whose
  visit hides its subqueries cannot be checked: a nested query in one stays
  joined to the roots and matches nothing at the inner level, so under
  :must-not it excludes nothing and the results are WRONG. Keep nested queries
  out of such queries. Lucene's ParentChildrenBlockJoinQuery is one, and is
  refused inside a nested query.

  INNER HITS. With :inner-hits, `search` and `search-store-snapshot` also
  return, on each hit, the children that matched this query; `search` shows
  the shape. A request inside another nested query that has one gives hits
  under each of ITS hits, as in ES. Requests are checked here, so a misspelled
  option or two requests of one name in one level throw at once. What the
  query matches does not change, and every other function ignores the
  request, except `candidate-page`, which refuses it.

  Returns an `org.replikativ.scriptum.NestedQuery`, which becomes Lucene's
  ToParentBlockJoinQuery when a search rewrites it.

  Options:
    :score-mode - how the matching children's scores become the parent's:
                  :avg (default, as in ES), :max, :min, :sum or :none
    :inner-hits - true, or a map of
                    :name   - their key in a hit's :inner-hits (default: path)
                    :size   - children per hit, best first (default 3, as in ES)
                    :fields - the children's stored fields to return
                              (default all)

  Example:
    (nested-query :comments (bool-query [[{:term [:comments.author \"alice\"]} :filter]
                                         [(IntField/newExactQuery \"comments.stars\" 5) :filter]])
                  {:score-mode :max :inner-hits {:size 5}})"
  ([path child-query]
   (nested-query path child-query {}))
  ([path child-query {:keys [score-mode inner-hits] :or {score-mode :avg}}]
   (let [path (name path)
         mode (case score-mode
                :avg ScoreMode/Avg
                :max ScoreMode/Max
                :min ScoreMode/Min
                :sum ScoreMode/Total
                :none ScoreMode/None
                (throw (ex-info "scriptum: :score-mode must be :avg, :max, :min, :sum or :none"
                                {:score-mode score-mode})))]
     (when-not (NestedQuery/isValidPath path)
       (throw (ex-info "scriptum: a nested path is non-empty field names joined by \".\""
                       {:path path})))
     (let [q (NestedQuery. path (clause->query child-query) ^ScoreMode mode nil
                           (when inner-hits (inner-hits-options path inner-hits)))]
       ;; Every level below this query is complete now, so a duplicate name in
       ;; one is reported here rather than at the first search.
       (inner-hits-requests q)
       q))))

;; --- Sorting ---
;;
;; ES's `sort`, for `search` and `search-store-snapshot`. A field sort reads
;; doc values, and in scriptum only numeric fields have them: IntField,
;; LongField, FloatField and DoubleField index SortedNumeric doc values, and
;; StringField and TextField index none. So a spec names its numeric :type,
;; which also picks the comparator that decodes those values, and :string and
;; :text are refused.
;;
;; A :nested spec sorts each root by the values of its children on one path,
;; through ToParentBlockJoinSortField. As in ES, the sort joins to the ROOTS
;; whatever the path's depth, so a root's replies two levels down are its
;; children here too: the roots' parents filter takes every document between
;; one root and the next, and the path filter picks the replies among them.

(def ^:private sort-types
  "Each sortable :type, as Lucene's SortField type and the bytes per point of
  the field scriptum indexes for it."
  {:int [SortField$Type/INT 4]
   :long [SortField$Type/LONG 8]
   :float [SortField$Type/FLOAT 4]
   :double [SortField$Type/DOUBLE 8]})

(defn- missing-value
  "The value a hit without one sorts as: the lowest or highest of `type`, as
  :first or :last and the order require.

  EXPLICIT, because Lucene's numeric default is 0: left unset, a hit without
  the field sorts among the zeros, between the negative values and the
  positive ones. The extremes are ES's, -Infinity and Infinity for :float and
  :double, so a hit that HAS the extreme ties with the missing ones, and the
  next spec, then the doc id, decides."
  [type missing reverse?]
  (let [low? (not= (= :first missing) (boolean reverse?))]
    (case type
      :int (Integer/valueOf (if low? Integer/MIN_VALUE Integer/MAX_VALUE))
      :long (Long/valueOf (if low? Long/MIN_VALUE Long/MAX_VALUE))
      :float (Float/valueOf (if low? Float/NEGATIVE_INFINITY Float/POSITIVE_INFINITY))
      :double (Double/valueOf (if low? Double/NEGATIVE_INFINITY Double/POSITIVE_INFINITY)))))

(defn- nested-sort-children
  "The children a sort's `:nested` spec reads, the documents on its :path that
  match its :filter, as the child filter ToParentBlockJoinSortField takes.

  Without a :filter it is the path's `NestedQuery/parentFilter`, whose bitsets
  are computed once per segment for every search and every reader of the
  segment. With one it is a FRESH producer per search. Its cache is keyed by
  segment core and lives as long as the producer, which is this search, so
  nothing accumulates however many distinct filters callers send; the cost is
  the filter's bitset per segment per search, about what running the filter
  costs. Sharing a producer per filter would need a cache keyed by callers'
  queries, which grows without bound.

  The filter is a child-level query, as in `nested-query`: over the children's
  full field names, with nested queries inside it joined to the path's
  objects, by the same binding and with the same errors.

  `field` must be named under the path, as a child's fields are: one that is
  not, such as \"stars\" for \"comments.stars\", is on none of the path's
  objects, and every root would sort as missing without a word."
  ^BitSetProducer [nested ^String field]
  (when-not (map? nested)
    (throw (ex-info "scriptum: a sort's :nested is a map of :path and :filter"
                    {:nested nested})))
  (when-let [unknown (seq (remove #{:path :filter} (keys nested)))]
    (throw (ex-info "scriptum: a sort's :nested takes only :path and :filter"
                    {:nested nested :unknown (vec unknown)})))
  (let [{:keys [path filter]} nested
        path (when (or (string? path) (keyword? path)) (name path))]
    (when-not (NestedQuery/isValidPath path)
      (throw (ex-info "scriptum: a sort's :nested :path is non-empty field names joined by \".\""
                      {:nested nested})))
    (when-not (.startsWith field (str path "."))
      (throw (ex-info (str "scriptum: a nested sort's :field is a field of the :path objects,"
                           " named under the path: \"" path ".<name>\", not \"" field "\"")
                      {:field field :path path})))
    (if (nil? filter)
      (NestedQuery/parentFilter path)
      (QueryBitSetProducer.
       (.childLevelQuery (NestedQuery. ^String path (clause->query filter) ScoreMode/None))))))

(defn- field-sort
  "One `{:field ...}` sort spec as {:sort-field :field :type}; see `search`.

  Every option is checked here, before a reader is opened. An unknown key is
  refused rather than ignored, as in an :inner-hits request, since a
  misspelled :order or :missing would otherwise sort by its default."
  [spec]
  (when-let [unknown (seq (remove #{:field :type :order :mode :missing :nested} (keys spec)))]
    (throw (ex-info "scriptum: a sort spec takes only :field, :type, :order, :mode, :missing and :nested"
                    {:spec spec :unknown (vec unknown)})))
  (let [{:keys [field type nested]} spec
        order (or (:order spec) :asc)
        missing (or (:missing spec) :last)
        mode (or (:mode spec) (if (= :desc order) :max :min))
        field (when (or (string? field) (keyword? field)) (name field))
        reverse? (= :desc order)]
    (when-not (seq field)
      (throw (ex-info "scriptum: a sort spec's :field is a non-empty string or keyword"
                      {:spec spec})))
    (when-not (contains? sort-types type)
      (throw (ex-info (if (#{:string :text} type)
                        (str "scriptum: cannot sort by a " type " field: sorting reads doc values,"
                             " and scriptum indexes them only for :int, :long, :float and :double"
                             " fields")
                        (str "scriptum: a sort spec's :type is required, one of :int, :long, :float"
                             " or :double: the type the field is indexed as, whose doc values the"
                             " sort reads"))
                      {:spec spec :type type})))
    (when-not (#{:asc :desc} order)
      (throw (ex-info "scriptum: a sort spec's :order is :asc or :desc" {:spec spec})))
    (when-not (#{:min :max} mode)
      (throw (ex-info (if (#{:avg :sum :median} mode)
                        (str "scriptum: sort :mode " mode " is not supported; use :min or :max")
                        "scriptum: a sort spec's :mode is :min or :max")
                      {:spec spec :mode mode})))
    (when-not (#{:first :last} missing)
      (throw (ex-info "scriptum: a sort spec's :missing is :first or :last" {:spec spec})))
    (let [^SortField$Type lucene-type (first (sort-types type))
          sf (if (nil? nested)
               (SortedNumericSortField. ^String field lucene-type (boolean reverse?)
                                        (if (= :max mode)
                                          SortedNumericSelector$Type/MAX
                                          SortedNumericSelector$Type/MIN))
               ;; The fourth argument, `order`, is NOT a sort direction: in
               ;; Lucene 10.3 the comparators read the children through
               ;; BlockJoinSelector MAX when it is true and MIN when false.
               (ToParentBlockJoinSortField. ^String field lucene-type (boolean reverse?)
                                            (= :max mode) (NestedQuery/rootsFilter)
                                            (nested-sort-children nested field)))]
      (.setMissingValue ^SortField sf (missing-value type missing reverse?))
      {:sort-field sf :field field :type type})))

(defn- sort-plan
  "The `:sort` option of a search as {:sort Sort :fields [{:field :type}]},
  or nil for no sort, which leaves the search exactly as it was.

  Built before a reader is opened, so a malformed spec opens nothing."
  [specs]
  (cond
    (nil? specs) nil
    (not (sequential? specs))
    (throw (ex-info "scriptum: :sort is a vector of sort specs" {:sort specs}))
    (empty? specs) nil
    :else
    (let [parts (mapv (fn [spec]
                        (cond
                          (= :score spec) {:sort-field SortField/FIELD_SCORE}
                          (= :doc-id spec) {:sort-field SortField/FIELD_DOC}
                          (map? spec) (field-sort spec)
                          :else (throw (ex-info (str "scriptum: a sort spec is :score, :doc-id"
                                                     " or a {:field ... :type ...} map")
                                                {:spec spec}))))
                      specs)]
      {:sort (Sort. ^"[Lorg.apache.lucene.search.SortField;"
              (into-array SortField (map :sort-field parts)))
       :fields (filterv :field parts)})))

(defn- check-sort-fields!
  "Throw unless every field `plan` sorts by is indexed in `reader` as its spec's
  :type says, in each segment that has it.

  Lucene refuses some mismatches itself, in terms of its own classes, and lets
  others through: a :nested sort reads the children's values without checking
  their width, so an :int sort of a :long field truncates them without a
  word. Points show the width, so :int cannot be told from :float, nor :long
  from :double. A field no segment holds is not an error: every hit lacks it."
  [^IndexReader reader plan]
  (doseq [{:keys [^String field type]} (:fields plan)
          ^LeafReaderContext ctx (.leaves reader)
          :let [^FieldInfo info (.fieldInfo (.getFieldInfos (.reader ctx)) field)]
          :when info]
    (let [doc-values (.getDocValuesType info)
          width (second (sort-types type))]
      (when-not (or (= DocValuesType/SORTED_NUMERIC doc-values)
                    (= DocValuesType/NUMERIC doc-values))
        (throw (ex-info (str "scriptum: cannot sort by \"" field "\": it has no numeric doc values,"
                             " which only :int, :long, :float and :double fields have")
                        {:field field :type type :doc-values (str doc-values)})))
      (when (and (pos? (.getPointDimensionCount info))
                 (not= width (.getPointNumBytes info)))
        (throw (ex-info (str "scriptum: \"" field "\" holds " (.getPointNumBytes info)
                             "-byte numbers, so it cannot be sorted as " type)
                        {:field field :type type :bytes (.getPointNumBytes info)}))))))

;; --- Search ---

(defn- nested-reader?
  "Whether any segment of `reader` has ever held a nested child."
  [^IndexReader reader]
  (boolean (some (fn [^LeafReaderContext ctx]
                   (.fieldInfo (.getFieldInfos (.reader ctx)) ^String nested-path-field))
                 (.leaves reader))))

(defn- ->query
  "Normalize Scriptum's public query forms against `reader`.

  ONLY ROOTS ARE RESULTS. Where `reader` holds nested children the query is
  filtered to roots, so a child never surfaces as a hit of its own and `:all`
  counts roots, as ES's `_count` does. MUST plus FILTER keeps the query's own
  score, so score-ordered pages are unaffected, and a continuation compares
  this output on both sides. A reader with no children gets the query
  unchanged — the same object.

  SO DOES A QUERY THAT RETURNS ONLY ROOTS BY ITSELF, as a top-level nested
  query does, or a bool requiring one: `NestedQuery/matchesOnlyRoots` proves
  it, conservatively. The filter would change neither its hits nor their
  scores, only the cost, and on a nested query the cost was most of the
  search: warm, over 200k roots with 10 children each, 9.3 ms filtered against
  1.1 ms not. A continuation then records the caller's query itself."
  [^DirectoryReader reader query]
  (let [q (cond
            (instance? org.apache.lucene.search.Query query)
            query

            (map? query)
            (let [[field value] (:term query)]
              (TermQuery. (Term. (name field) (str value))))

            (string? query)
            (let [fields (into-array String
                                     (sort (org.apache.lucene.index.FieldInfos/getIndexedFields
                                            reader)))]
              (if (zero? (alength fields))
                (MatchAllDocsQuery.)
                (.parse (MultiFieldQueryParser. fields (StandardAnalyzer.)) ^String query)))

            (= :all query)
            (MatchAllDocsQuery.)

            :else
            (throw (ex-info (str "scriptum: unsupported query " (pr-str query)
                                 " — pass :all, {:term [field value]}, a string, "
                                 "or a Lucene Query")
                            {:query query})))]
    (if (and (nested-reader? reader)
             (not (NestedQuery/matchesOnlyRoots q)))
      (-> (BooleanQuery$Builder.)
          (.add ^Query q BooleanClause$Occur/MUST)
          (.add roots-query BooleanClause$Occur/FILTER)
          (.build))
      q)))

(defn- field-filter
  "Whether to return a stored field, by name: every one when `fields` is empty."
  [fields]
  (if (seq fields) (set (map name fields)) (constantly true)))

(defn- stored-field-map
  "Document `doc`'s stored fields that `keep?` accepts, as name -> string."
  [^StoredFields stored-fields doc keep?]
  (into {}
        (comp (filter (fn [^IndexableField f]
                        (keep? (.name f))))
              (map (fn [^IndexableField f]
                     [(.name f) (.stringValue f)])))
        (.getFields (.document stored-fields (int doc)))))

(defn- hits->results
  [^IndexSearcher searcher hits fields]
  (let [sf (.storedFields searcher)
        keep? (field-filter fields)]
    (mapv (fn [^ScoreDoc sd]
            (assoc (stored-field-map sf (.-doc sd) keep?)
                   :doc-id (.-doc sd)
                   :score (.-score sd)))
          hits)))

(defn- top-results
  "The best `limit` hits of `q` as result maps: by score, or by the sort of
  `plan` (`sort-plan`), each then with its :sort-values.

  Without a sort, exactly the search `search` has always run. With one, scores
  are still computed for the hits, so :score keeps its meaning whatever the
  sort; a field sort alone would leave it NaN."
  [^IndexSearcher searcher ^Query q limit plan fields]
  (if-let [^Sort sort (:sort plan)]
    (let [hits (.-scoreDocs (.search searcher q (int limit) sort true))]
      (mapv (fn [result ^FieldDoc hit]
              (assoc result :sort-values (vec (.-fields hit))))
            (hits->results searcher hits fields)
            hits))
    (hits->results searcher (.-scoreDocs (.search searcher q (int limit))) fields)))

(defn- sibling-offset
  "The position of `doc`, a document on `path` in `ctx`'s segment (leaf-relative
  id), among its parent's children on `path`: ES's `_nested.offset`, the index
  of its object in its parent's array.

  Those children are the documents on `path` between the previous document on
  the parent's path and `doc`'s parent. By post-order the parent is the first
  document on its path after `doc`, and everything on `path` between that
  previous one and it is the parent's. The parents' bitset and the postings
  both still hold deleted documents, so a replaced block keeps its own range
  until a merge drops it, and nothing of it is counted for a live parent."
  ^long [^LeafReaderContext ctx ^long doc ^String path]
  (let [^BitSetProducer parent-filter (NestedQuery/parentFilter (first (path-line path)))
        ^BitSet parents (.getBitSet parent-filter ctx)
        start (if (and parents (pos? doc))
                (inc (.prevSetBit parents (int (dec doc))))
                0)
        ^PostingsEnum siblings (.postings (.reader ctx) (Term. nested-path-field path)
                                          (int PostingsEnum/NONE))]
    (loop [d (.advance siblings (int start))
           n 0]
      (if (< d doc)
        (recur (.nextDoc siblings) (inc n))
        n))))

(defn- path-offsets
  "The offsets of `doc` (leaf-relative, on `path`) and of its ancestors, from
  the root down: one per segment of `path`, ES's `_nested` chain. A reply at
  [1 0] is the first reply of the root's second comment.

  An ancestor on path P is the first document on P after `doc`, by post-order."
  [^LeafReaderContext ctx doc ^String path]
  (conj (mapv (fn [^String above]
                (let [^BitSetProducer filter (NestedQuery/parentFilter above)
                      ^BitSet docs (.getBitSet filter ctx)]
                  (sibling-offset ctx (.nextSetBit docs (int doc)) above)))
              (reverse (butlast (path-line path))))
        (sibling-offset ctx doc path)))

(defn- inner-hits
  "The `:inner-hits` of `doc`, a hit among the documents `parents` marks (the
  roots for a top-level hit): for each request, its matching children of
  `doc`, best first, and how many there are. `sf` reads their stored fields.

  `doc`'s range is every document between the previous one `parents` marks
  and it, which a request's own path filter narrows to its level. The
  children of each child hit are found the same way, with the documents on
  the child's path as the parents.

  THE RANGE SIZES THE COLLECTOR, since no request can match more of it. A
  TopScoreDocCollector fills its whole heap before it collects, so one sized
  by :size or by the index costs time and memory with those, not with the
  block; and an empty range needs no search at all."
  [^IndexSearcher searcher ^StoredFields sf requests ^BitSetProducer parents doc]
  (let [leaves (.leaves (.getIndexReader searcher))
        ^LeafReaderContext leaf (.get leaves (ReaderUtil/subIndex (int doc) leaves))
        local (- (long doc) (.-docBase leaf))
        ;; As ParentChildrenBlockJoinQuery finds it: after the previous parent.
        ^BitSet parent-docs (.getBitSet parents leaf)
        block-size (if (and parent-docs (pos? local))
                     (- local (inc (.prevSetBit parent-docs (int (dec local)))))
                     0)
        child-hit (fn [{:keys [path children]} keep? ^ScoreDoc sd]
                    (let [child (.-doc sd)
                          ^LeafReaderContext ctx (.get leaves (ReaderUtil/subIndex child leaves))
                          offsets (path-offsets ctx (- child (.-docBase ctx)) path)]
                      (cond-> (assoc (stored-field-map sf child keep?)
                                     :doc-id child
                                     :score (.-score sd)
                                     :nested-path path
                                     :offset (peek offsets)
                                     :path-offsets offsets)
                        (seq children)
                        (assoc :inner-hits (inner-hits searcher sf children
                                                       (NestedQuery/parentFilter path) child)))))]
    (into {}
          (map (fn [{:keys [name size fields query] :as request}]
                 (if (zero? block-size)
                   [name {:total 0 :hits []}]
                   (let [q (ParentChildrenBlockJoinQuery. parents ^Query query (int doc))
                         ;; A collector of size 0 is refused, so count then.
                         n (min (long size) block-size)
                         ;; An unbounded threshold makes the total exact, past
                         ;; the 1000 at which Lucene would stop counting.
                         ^TopDocs top (when (pos? n)
                                        (.search searcher q (TopScoreDocCollectorManager.
                                                             (int n) Integer/MAX_VALUE)))
                         keep? (field-filter fields)]
                     [name {:total (if top (.value (.-totalHits top)) (long (.count searcher q)))
                            :hits (mapv #(child-hit request keep? %)
                                        (when top (.-scoreDocs top)))}]))))
          requests)))

(defn- with-inner-hits
  "`results`, top-level hits, each with its `:inner-hits` when `requests` has
  any; otherwise `results` itself, untouched."
  [^IndexSearcher searcher requests results]
  (if (seq requests)
    (let [sf (.storedFields searcher)]
      (mapv #(assoc % :inner-hits (inner-hits searcher sf requests roots-bitset (:doc-id %)))
            results))
    results))

(defn search
  "Search a branch. Returns a vector of maps with :doc-id, :score, and field values.

  query can be:
    - A Lucene Query object
    - A map {:term [field value]} for a term query
    - A string (matches all documents containing this term in any field)

  Only root documents are results. `nested-query` matches children but returns
  their roots, with the root's stored fields only, unless it asks for inner
  hits.

  INNER HITS. When `query` holds nested queries with :inner-hits, each result
  also has :inner-hits, from each request's name to the children of THAT hit
  that match the request's child query:

    {:inner-hits {\"comments\" {:total 2
                               :hits [{\"comments.author\" \"alice\"
                                       :doc-id 7 :score 1.3
                                       :nested-path \"comments\"
                                       :offset 1 :path-offsets [1]}
                                      ...]}}}

  :total counts every matching child, exactly; :hits holds up to the
  request's :size of them, by score (the child query's alone) and then doc id.
  A child hit has its stored fields under their full names, filtered by the
  request's :fields. :offset is its position in its parent's array of
  :nested-path objects, ES's `_nested.offset`, and :path-offsets the same for
  each object above it, from the root down, so [1 0] is the first reply of the
  second comment.

  A request inside another nested query with a request is answered under each
  of that query's hits, on each child hit's own :inner-hits, as in ES. Inside
  one WITHOUT a request, it is answered at the nearest level that has one, or
  at the top: its hits are the matching children whose ancestors match each
  nested query in between, the objects through which the hit matched. ES
  ignores such a request instead, so here it adds keys ES would not return,
  and two of one name landing on one level are refused where ES runs the
  query: give each a distinct :name, or put :inner-hits on the enclosing
  query. A request under a :must-not clause is not answered, as in ES.
  Without requests the results are exactly what they would be otherwise.

  SORT. Results come best score first, then in index order, unless :sort
  names an order: a vector of specs, each breaking the ties of the one before
  it, with the doc id breaking the last ones, as ES's `sort`.

    :score   - by score, best first
    :doc-id  - by doc id, i.e. index order
    {:field   \"price\"   ; string or keyword
     :type    :long      ; REQUIRED: :int, :long, :float or :double, as indexed
     :order   :asc       ; or :desc. Default :asc
     :mode    :min       ; which of several values counts: :min or :max.
                         ; Default :min for :asc and :max for :desc, as in ES
     :missing :last      ; where hits without a value go, in either order:
                         ; :first or :last. Default :last, as in ES
     :nested  {:path \"comments\" :filter child-query}}

  ONLY NUMERIC FIELDS SORT. A sort reads doc values, and scriptum indexes
  them for :int, :long, :float and :double fields only, so :type :string or
  :text is refused. So is a field indexed at another width than :type
  names, when the search finds it; :int cannot be told from :float, nor :long
  from :double, so name the right one. :mode chooses among a multi-valued
  field's values, and under :nested among the values of every child it
  reads; ES's :avg, :sum and :median are not supported.

  NESTED SORT. With :nested, each root sorts by :field on its children on
  :path that match :filter (default every child on the path), as in ES. A
  root with no such child has no value and goes where :missing says. The
  sort joins to the roots at any depth, so a :path of \"comments.replies\"
  sorts each root by all of its replies. :filter is a child-level query as in
  `nested-query`: over the children's full field names, with nested queries
  in it joined to the path's objects. Without :nested a spec reads the root's
  own field, so one only children carry leaves every root without a value.

  :field is named under :path (\"comments.stars\"), and a field that is not
  is refused. A field of objects further down needs THEIR :path: under :path
  \"comments\", \"comments.replies.stars\" is read on the comments, which
  do not have it. That is not refused, since a dotted name may also be a
  comment's own field.
  Not supported: ES's per-level filters (`nested.nested`), :max-children and
  a numeric :missing, which are refused, and an ascending :score. A deep
  :path without per-level filters reads all of its objects under each root.

  A sorted result also has :sort-values, its value for each spec in order:
  the score as a Float, the doc id as an Integer, and a field's value as the
  Integer, Long, Float or Double its :type reads. A hit without a value shows
  the value it sorted as, as ES does: the type's minimum or maximum, and
  -Infinity or Infinity for :float and :double. :score is still the query's
  score. Without :sort, or with an empty one, the results are exactly what
  they would be otherwise, with no :sort-values.

  Options:
    :limit - max results (default 10)
    :fields - fields to retrieve (default: all stored fields)
    :sort - how to order results (default: by score); see above
    :reader - search THIS reader instead of opening one (see below)

  BY DEFAULT THIS OPENS A FRESH NRT READER, so it reflects the writer's state
  including uncommitted changes — add a document and it is findable before any
  commit. That is the semantics a git-like writer wants and it is not free:
  `DirectoryReader.open(writer)` flushes every in-memory buffer, so a loop that
  alternates writing and searching materializes a segment PER SEARCH. Measured
  at 5.08 ms per write-then-search cycle against 0.159 ms reusing a reader —
  32x, and the cost is segment churn rather than reader construction, which is
  cheap (0.016 ms at one segment, 0.121 ms at 54).

  So pass `:reader` when searching repeatedly without writing, or when writing
  and searching in a loop. `snapshot`, `with-snapshot` and `open-reader-at`
  hand out exactly the right object, which is also what makes this compose with
  time travel. Whoever opens the reader closes it; scriptum owns no lifecycle
  here, deliberately.

  A held reader is a POINT IN TIME. It will not show later writes, and — more
  sharply — it will still return documents deleted since, so a caller filtering
  on identity must expect rows it has already removed. Reopen or take a fresh
  `snapshot` to move forward.

  Scriptum caches no searcher of its own, and that is a decision rather than an
  omission: a cached NRT searcher refreshed on `commit!` was measured to break
  read-your-own-writes, resurrect deleted documents between refreshes, and miss
  `merge-from!` entirely — 5 documents against 13 — because that path commits
  inside the Java layer without passing through `commit!`. The realistic gain
  was 1.05-3.5x on a mixed query load, which is a poor price for those."
  ([sw query]
   (search sw query {}))
  ([sw query {:keys [limit fields reader] sort-specs :sort :or {limit 10}}]
   (let [^BranchIndexWriter writer (->writer sw)
         ;; From the caller's query, before ->query wraps it, and before a
         ;; reader is opened for a request that is refused.
         requests (inner-hits-requests query)
         plan (sort-plan sort-specs)
         own-reader? (nil? reader)
         ^DirectoryReader reader (or reader (.openReader writer))]
     (try
       (check-sort-fields! reader plan)
       (let [searcher (IndexSearcher. reader)
             q (->query reader query)]
         (with-inner-hits searcher requests (top-results searcher q limit plan fields)))
       ;; Close only what we opened. A caller-supplied reader outlives this
       ;; call by design — that is the whole point of passing one.
       (finally
         (when own-reader? (.close reader)))))))

(defn open-store-snapshot
  "Open the immutable konserve index state named by `address`.

  Unlike `open-store-index`, this does not resolve or create a branch and never
  opens an IndexWriter. The returned Closeable owns one logical lease on a
  read-only Directory and DirectoryReader pinned to the exact snapshot address.
  Opens of the same store/cache/address share that physical resource safely;
  it closes after the last lease. Branch commits cannot change what it sees.

  The caller must keep `address` in the `extra-snapshots` root set passed to
  `scriptum.konserve/gc!` for as long as the handle may need to be reopened.
  An already-open reader remains usable from its materialized files, but an
  unrooted snapshot is intentionally eligible for durable collection."
  ^StoreSnapshot [store ^String cache address]
  (snapshot-lease (acquire-snapshot-resource! store cache address) address))

(defn retain-store-snapshot
  "Return an independent closeable lease on the same immutable snapshot.

  The physical Directory and DirectoryReader remain open until every retained
  lease closes. This is the operation immutable DB wrappers use when preparation
  returns a new wrapper over an unchanged generation: sharing the same
  StoreSnapshot object gives two owners one close bit and lets either invalidate
  the other. A Cleaner releases an abandoned logical lease eventually, but
  callers should close explicitly for deterministic cache/resource reclamation."
  ^StoreSnapshot [^StoreSnapshot snapshot]
  (let [resource (:resource snapshot)]
    (locking snapshot-resource-lock
      (when @(:closed? snapshot)
        (throw (ex-info "scriptum: cannot retain a closed snapshot lease"
                        {:snapshot-address (:snapshot-address snapshot)})))
      (let [resources (.get snapshot-resources (:store resource))]
        (when-not (identical? resource (get resources (:resource-key resource)))
          (throw (ex-info "scriptum: snapshot resource is no longer registered"
                          {:snapshot-address (:snapshot-address snapshot)})))
        (swap! (:refs resource) inc)))
    (snapshot-lease resource (:snapshot-address snapshot))))

(defn search-store-snapshot
  "Search an immutable `StoreSnapshot`, returning the same result vector as
  `search` without requiring a live branch or writer.

  Options are `:limit` (default 10), `:fields` and `:sort`, which orders the
  results as in `search`, nested sorts included, and gives each its
  :sort-values. Nested queries' inner hits come back as from `search`. For
  complete, resumable candidate enumeration use `candidate-page` instead."
  ([snapshot query]
   (search-store-snapshot snapshot query {}))
  ([^StoreSnapshot snapshot query {:keys [limit fields] sort-specs :sort :or {limit 10}}]
   (let [requests (inner-hits-requests query)
         plan (sort-plan sort-specs)
         ^DirectoryReader reader (:reader snapshot)
         searcher (IndexSearcher. reader)]
     (check-sort-fields! reader plan)
     (with-inner-hits searcher requests
       (top-results searcher (->query reader query) limit plan fields)))))

(defn count-store-snapshot
  "Return the exact number of documents matching `query` in an immutable
  `StoreSnapshot` without materializing hits.

  This is the selectivity primitive for callers choosing between an inverted
  index and a primary scan.  It uses the snapshot's already-open reader, so the
  estimate names exactly the same generation as a subsequent candidate scan.

  On an index holding nested documents it counts ROOTS, as `search` returns
  them: `:all` is the number of roots, and nested children are not counted.
  Inner-hits requests change no count, so they are ignored."
  [^StoreSnapshot snapshot query]
  (let [^DirectoryReader reader (:reader snapshot)
        searcher (IndexSearcher. reader)]
    (.count searcher (->query reader query))))

(defn candidate-page
  "Return one resumable page of candidates from an immutable snapshot.

  The envelope is stable for the lifetime of the snapshot:

    {:snapshot-address <address>
     :candidates         [{:doc-id n :score f ...stored fields...} ...]
     :continuation       {:version 3 :snapshot-address <address>
                          :query <lucene-query>
                          :doc-id n :score f} ; nil when exhausted
     :exhausted?         boolean
     :ordering           :score-desc-doc-id-asc}

  `:continuation` is passed back as `:after`. It is deliberately bound to the
  snapshot address: resuming it against another generation throws instead of
  silently skipping or repeating candidates. Lucene's `searchAfter` supplies
  the ordering, so callers can keep requesting pages until `:exhausted?`
  without imposing a fixed top-N cutoff.

  `:score` and the score-first `:ordering` describe Lucene's paging cursor,
  not application semantics. In particular, the analyzer-free `term-query`
  and `prefix-query` builders use constant scores. A PostgreSQL adapter must
  recheck candidates and compute `ts_rank` or any other user-visible rank from
  PostgreSQL semantics rather than interpreting this score.

  Options:
    :page-size - positive number of candidates to return (default 100)
    :after     - continuation from the preceding page, or nil
    :fields    - stored fields to include (default all)
    :query-id  - optional caller-supplied stable query fingerprint
    :order     - :score (default) or :doc-id

  `:doc-id` uses Lucene's exact index order without computing scores. It is the
  cheaper collector for callers that need a complete candidate set and apply
  their own authoritative predicate/ranking afterwards. Its continuation is
  still snapshot- and query-bound, but its candidates have NaN `:score` values
  because no score was computed. Index order is stable only within the named
  immutable snapshot; never carry this ordering across generations.

  The opaque continuation stores Lucene's normalized Query and checks its
  structural equality on resume. This makes changing the actual query between
  pages an error even when `:query-id` is omitted or accidentally reused.
  `:query-id` remains useful as an adapter-owned semantic fingerprint in
  addition to that structural check; it is copied into the continuation and
  checked on resume.

  On an index holding nested documents the candidates are ROOTS only, as in
  `search`; the continuation's query then carries the root filter, unless the
  query returns only roots by itself, as a nested query does.

  A query requesting inner hits is REFUSED rather than paged without them.
  Candidates come back with no children, so the request could only be
  dropped, and a caller relying on it would find out from missing data.
  Answering it would run a child search per candidate on every page, work a
  complete scan for an external recheck has no use for. Use
  `search-store-snapshot` for inner hits."
  ([snapshot query]
   (candidate-page snapshot query {}))
  ([^StoreSnapshot snapshot query {:keys [page-size after fields query-id order]
                                   :or {page-size 100 order :score}}]
   (when-not (and (integer? page-size)
                  (pos? page-size)
                  (< page-size Integer/MAX_VALUE))
     (throw (ex-info "scriptum: page-size must be a positive integer below Integer/MAX_VALUE"
                     {:page-size page-size})))
   (when-not (contains? #{:score :doc-id} order)
     (throw (ex-info "scriptum: candidate order must be :score or :doc-id"
                     {:order order})))
   (when-let [requests (seq (inner-hits-requests query))]
     (throw (ex-info (str "scriptum: candidate-page returns no inner hits; drop :inner-hits"
                          " from the nested queries, or use search-store-snapshot")
                     {:type :scriptum/inner-hits-unsupported
                      :inner-hits (mapv :name requests)})))
   (let [address (:snapshot-address snapshot)
         ^DirectoryReader reader (:reader snapshot)
         searcher (IndexSearcher. reader)
         q (->query reader query)]
     (when (and after
                (or (not= (if (= :doc-id order) 4 3) (:version after))
                    (not= address (:snapshot-address after))
                    (not= query-id (:query-id after))
                    (not= q (:query after))
                    (not (integer? (:doc-id after)))
                    (if (= :doc-id order)
                      (not= :doc-id (:order after))
                      (not (number? (:score after))))))
       (throw (ex-info "scriptum: continuation does not belong to this snapshot/query"
                       {:type :scriptum/continuation-mismatch
                        :snapshot-address address
                        :query-id query-id
                        :order order
                        :continuation after})))
     (let [^ScoreDoc after-doc (when after
                                 (if (= :doc-id order)
                                   (FieldDoc. (int (:doc-id after)) Float/NaN
                                              (object-array
                                               [(int (:doc-id after))]))
                                   (ScoreDoc. (int (:doc-id after))
                                              (float (:score after)))))
           ;; Ask for one extra candidate so exhaustion is exact even when the
           ;; remaining hit count is exactly one full page.
           top-docs (if (= :doc-id order)
                      (.searchAfter searcher after-doc q (int (inc page-size))
                                    Sort/INDEXORDER false)
                      (.searchAfter searcher after-doc q (int (inc page-size))))
           score-docs (vec (.-scoreDocs top-docs))
           more? (> (count score-docs) page-size)
           page-hits (if more? (subvec score-docs 0 page-size) score-docs)
           candidates (hits->results searcher page-hits fields)
           last-hit (peek page-hits)]
       {:snapshot-address address
        :candidates candidates
        :continuation (when more?
                        (cond->
                         {:version (if (= :doc-id order) 4 3)
                          :snapshot-address address
                          :query-id query-id
                          :query q
                          :doc-id (.-doc ^ScoreDoc last-hit)}
                          (= :doc-id order) (assoc :order :doc-id)
                          (= :score order)
                          (assoc :score (.-score ^ScoreDoc last-hit))))
        :exhausted? (not more?)
        :ordering (if (= :doc-id order)
                    :doc-id-asc
                    :score-desc-doc-id-asc)}))))

;; --- Snapshots & Time-Travel ---

(defn list-snapshots
  "List all available snapshots (commit points) for this branch.

  Returns a vector of maps with :generation, :snapshot-id, :timestamp,
  :message, :branch, :segment-count, :parent-ids, and :custom-metadata.

  :custom-metadata is a map of any non-scriptum keys stored in commit user-data."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (mapv (fn [m]
            (let [base {:generation (.get m "generation")
                        :snapshot-id (.get m "snapshotId")
                        :segment-count (.get m "segmentCount")
                        :timestamp (.get m "timestamp")
                        :message (.get m "message")
                        :branch (.get m "branch")
                        :parent-ids (.get m "parentIds")}
                  custom (.get m "customMetadata")]
              (if custom
                (assoc base :custom-metadata (into {} custom))
                base)))
          (.listSnapshots writer))))

(defn open-reader-at
  "Open a reader at a specific commit generation (time-travel).

  The caller is responsible for closing the reader.
  Throws if the generation has been GC'd."
  ^DirectoryReader [sw ^long generation]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.openReaderAt writer generation)))

(defn commit-available?
  "Check if a specific commit generation is still available (not GC'd)."
  [sw ^long generation]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.isCommitAvailable writer generation)))

(defn find-generation
  "Find the commit generation matching a custom metadata key/value.

  mode can be:
    :exact - exact match (default)
    :floor - latest commit whose metadata value <= target (for monotonic values like tx IDs)

  Returns nil if no match, or a map with :generation (and :indexed-value for :floor mode).

  Example:
    (find-generation writer \"datahike/tx\" \"536870915\")
    (find-generation writer \"datahike/tx\" \"536870915\" :floor)"
  ([sw ^String key ^String value]
   (find-generation sw key value :exact))
  ([sw ^String key ^String value mode]
   (let [^BranchIndexWriter writer (->writer sw)
         mi (->metadata-index sw)
         branch (.getBranchName writer)]
     (if mi
       (case mode
         :exact (metadata/find-exact mi branch key value)
         :floor (metadata/find-floor mi branch key value))
       ;; Fallback for raw BranchIndexWriter (shouldn't happen normally)
       nil))))

(defn snapshot
  "Take an immutable snapshot (DirectoryReader) of the current branch.
   The caller is responsible for closing the reader."
  ^DirectoryReader [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.openReader writer)))

(defn with-snapshot
  "Execute f with an immutable snapshot reader. Reader is closed after."
  [sw f]
  (with-open [reader (snapshot sw)]
    (f reader)))

;; --- GC ---

(defn gc!
  "Garbage collect old commit points and unreferenced segment files.

  Only callable on the main branch writer. Scans all branches to determine
  which files are still needed before removing anything.

  IT RECLAIMS NOTHING WHILE A BRANCH STILL SHARES FILES WITH MAIN, which after
  an ordinary fork is always. Protection is per COMMIT POINT: one is spared if
  it references any file some branch references, and a fresh fork shares every
  base segment by construction. Measured over 6 commits:

    no branch                  6 removed
    one fork, untouched        0 removed   (and the call adds a commit point)
    one fork, closed           0 removed
    fork force-merged onto
      its own segment          7 removed
    empty branch directory     6 removed

  So the condition is narrower than `a branch exists`: a branch that has merged
  away its inherited segments stops protecting them, and an empty directory
  protects nothing. But the common case — fork and keep working — does pin every
  commit point on main indefinitely, and a call that reclaims nothing still adds
  one, so history grows.

  The conservatism is in the safe direction: nothing is deleted that a branch
  might need. Fixing it means protecting FILES rather than commit points, which
  Lucene's deletion-policy interface cannot express directly.

  The store-backed model does not have the SHARING problem — reachability is
  computed across every branch's manifest, so a shared segment is protected by
  being named rather than by freezing the commit point that names it. It still
  needs `retain!` to drop commit points before anything becomes unreachable;
  neither model collects history you have not asked it to drop.

  before: java.time.Instant — delete commits older than this
  Returns the number of commit points removed."
  [sw ^Instant before]
  (when (store-backed? sw)
    ;; A store-backed index collects by reachability from the live manifests,
    ;; not by ageing commit points out of a directory — and its cutoff has to
    ;; be derived from konserve.gc-guard BEFORE the manifests are walked, which
    ;; `scriptum.konserve/gc!` does and this cannot.
    (throw (ex-info "scriptum: use scriptum.konserve/gc! for a store-backed index"
                    {:branch (.getBranchName (->writer sw))})))
  (let [^BranchIndexWriter writer (->writer sw)
        mi (->metadata-index sw)
        removed (.gc writer before)]
    ;; Rebuild metadata index from surviving snapshots
    (when mi
      (let [base-path (str (.getBasePath writer))
            ;; Collect surviving snapshots from main branch
            main-snaps (list-snapshots sw)
            ;; Also collect from all known branches
            branch-names (discover-branches base-path)
            snapshots-by-branch
            (reduce
             (fn [acc bname]
               ;; A branch we cannot read is OMITTED, and omission now means
               ;; "leave its entries alone" rather than "it has none" — see
               ;; `metadata/rebuild-from-snapshots!`. The common reason to land
               ;; here is LockObtainFailedException from a branch whose writer is
               ;; open, i.e. the documented main+feature workflow, and erasing
               ;; that branch's metadata on every collection of main is not a
               ;; defensible reading of a lock being held.
               (let [bw (try (BranchIndexWriter/open (->path base-path) bname
                                                     (StandardAnalyzer.))
                             (catch Exception _ nil))]
                 (if-not bw
                   acc
                   (try
                     (assoc acc bname
                            (mapv (fn [m]
                                    {:generation (.get m "generation")
                                     :custom-metadata
                                     (when-let [cm (.get m "customMetadata")]
                                       (into {} cm))})
                                  (.listSnapshots bw)))
                     (catch Exception _ acc)
                     ;; `.close` in a finally: it was after `.listSnapshots`, so a
                     ;; throw there leaked the writer AND left its lock held.
                     (finally (.close bw))))))
             {(.getBranchName writer) (mapv (fn [s] {:generation (:generation s)
                                                     :custom-metadata (:custom-metadata s)})
                                            main-snaps)}
             branch-names)]
        (metadata/rebuild-from-snapshots! mi snapshots-by-branch)
        (metadata/flush-index! mi)))
    removed))

;; --- Accessors ---

(defn num-docs
  "Returns the number of documents in this branch (excluding deletions).

  Counts LUCENE documents, so every nested child counts as one, as in ES's
  index-stats `docs.count`. For the number of roots use
  `(count-store-snapshot snap :all)`, or count `roots-query` over any reader:
  `(.count (IndexSearcher. reader) roots-query)`."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.numDocs writer)))

(defn max-doc
  "Returns the total number of documents (including deletions).

  Counts Lucene documents, nested children included; see `num-docs`."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.maxDoc writer)))

(defn branch-name
  "Returns the branch name."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.getBranchName writer)))

(defn base-path
  "Returns the base path of the index."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (str (.getBasePath writer))))

(defn main-branch?
  "Returns true if this is the main (trunk) branch."
  [sw]
  (let [^BranchIndexWriter writer (->writer sw)]
    (.isMainBranch writer)))

(defn merge-from!
  "Merge segments from a source branch into this branch.

  Uses reader-based addIndexes to avoid lock conflicts with source writer."
  [target source]
  (let [^BranchIndexWriter tw (->writer target)
        ^BranchIndexWriter sw (->writer source)]
    ;; RECORD THE LINEAGE BEING MERGED IN, so the commit that follows names it
    ;; as a parent. Without this the merged branch's history is not an ancestor
    ;; of the result: it survives as segments, but nothing walking parents can
    ;; reach it, and the head address stops covering it.
    ;; COMMIT THE SOURCE FIRST, THEN RECORD, THEN MERGE — and the ordering took
    ;; two attempts to get right, so it is worth spelling out. `mergeFrom` commits
    ;; the source (for a consistent read), then commits the TARGET twice: once
    ;; pre-merge and once for the merge itself.
    ;;
    ;; Recording before that sequence attached the source's PRE-commit head — not
    ;; the state actually merged. Recording after it attached nothing at all: the
    ;; target's own commits inside `mergeFrom` had already consumed and cleared
    ;; the pending set, so the address sat in an atom nobody read, and the merged
    ;; lineage was not an ancestor of the result by any route.
    ;;
    ;; Committing the source ourselves makes its address the merged state, and
    ;; recording it before `mergeFrom` lets the target's pre-merge commit carry
    ;; it — which the merge commit then descends from. Both invariants hold: the
    ;; merged lineage is reachable, and it is the lineage that was merged. The
    ;; source commit inside `mergeFrom` is then a no-op, since nothing changed.
    (if (and (store-backed? target) (store-backed? source))
      (do
        ;; Commit the source HERE, so the address recorded is the state the merge
        ;; will actually read, and tell `mergeFrom` not to commit it again —
        ;; `commit` always writes fresh commit data, so it is never a no-op and
        ;; would supersede the address with one nothing points at.
        (.commit sw "Pre-merge snapshot")
        (when-let [a (snapshot-address source)]
          (swap! (:pending-parents (:backing target)) conj a))
        (.mergeFrom tw sw false))
      (.mergeFrom tw sw))))

(defn close!
  "Close a branch writer and its resources."
  [sw]
  (if (generation? sw)
    (let [{:keys [status]} @(get-in sw [:backing :lifecycle])
          transferred? @(get-in sw [:backing :publication-hold-transferred?])]
      ;; Closing an unsealed private generation must never invoke Lucene's
      ;; commit-on-close. A sealed one has already closed its writer and only
      ;; retains the publication guard.
      (cond
        transferred? (do (cleanup-generation-workspace! sw) nil)
        (= :open status) (abort-generation! sw)
        :else (release-generation! sw)))
    (let [^BranchIndexWriter writer (->writer sw)
          mi (->metadata-index sw)]
      (when mi
        (metadata/close-index! mi))
      ;; ONE close. `BranchIndexWriter.close` closes the Directory it was given —
      ;; `createOver`'s javadoc used to claim the caller owned it, and closing it
      ;; again here on that basis threw AlreadyClosedException on any Directory
      ;; that reports being closed.
      (.close writer))))

(defn abort!
  "Discard uncommitted changes and close a writer without publishing them.

  This is the failure-path counterpart to `close!`: ordinary close uses
  Lucene's commit-on-close semantics, while abort delegates to
  `IndexWriter.rollback`. For a konserve-backed writer its Directory is closed
  without a `syncMetaData` flip, so the branch manifest remains at its last
  successful commit. The writer must not be used afterwards."
  [sw]
  (if (generation? sw)
    (abort-generation! sw)
    (let [^BranchIndexWriter writer (->writer sw)
          mi (->metadata-index sw)]
      ;; Rollback is the load-bearing action: a metadata close failure must not
      ;; leave a commit-on-close writer alive for later accidental publication.
      (try
        (.rollback writer)
        (finally
          (when mi
            (metadata/close-index! mi)))))))
