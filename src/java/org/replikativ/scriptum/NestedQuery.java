package org.replikativ.scriptum;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.ParentChildrenBlockJoinQuery;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.search.join.ToChildBlockJoinQuery;
import org.apache.lucene.search.join.ToParentBlockJoinQuery;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.StringHelper;

/**
 * Elasticsearch's {@code nested} query over scriptum's block joins: matches the documents on
 * {@link #getParentPath()} (the roots when it is null) that have a nested child on {@link
 * #getPath()} matching {@link #getChildQuery()}. scriptum.core's {@code nested-query} builds it.
 *
 * <p>PATHS. A path is dot-joined field names, one per nesting level: a {@code replies} field inside
 * a {@code comments} object is {@code "comments.replies"}. Every child document carries its path
 * in {@link BranchIndexWriter#NESTED_PATH_FIELD}, and roots carry nothing.
 *
 * <p>WHY NOT A {@link ToParentBlockJoinQuery} DIRECTLY. Which documents are the parents depends on
 * where the query sits. As in ES, a nested query joins to its nearest ENCLOSING nested query, or
 * to the roots at top level, so an inner query's parents are known only once the query around it
 * is built. A ToParentBlockJoinQuery exposes neither its parents filter nor its score mode, so it
 * cannot be rebound then. This class keeps both as data, is bound when an enclosing NestedQuery is
 * constructed, and becomes a ToParentBlockJoinQuery only in {@link #rewrite}, which every search,
 * count, bitset and delete runs before it asks for a Weight.
 *
 * <p>WHY THE JOIN IS RIGHT AT EVERY LEVEL. A block is its root's tree in post-order: each nested
 * object's own children come before it, and the root comes last. A block join maps a matching
 * child to the next parent after it. With parents = every document on path P, the next one after a
 * document under P is that document's own P ancestor: post-order writes the ancestor last in its
 * own subtree, and nothing else in that subtree is on P, since everything below it has a longer
 * path. This holds for any ancestor, not only the parent, so a query on {@code "a.b.c"} inside one
 * on {@code "a"} joins each c to its own a, and a top-level query on {@code "comments.replies"}
 * joins each reply straight to its root.
 *
 * <p>BINDING NEVER GUESSES, BUT IT SEES ONLY WHAT {@link Query#visit} SHOWS. Binding walks the
 * query types whose clauses keep their meaning when rebuilt ({@code BooleanQuery}, {@code
 * BoostQuery}, {@code ConstantScoreQuery} and {@code DisjunctionMaxQuery}), and refuses a nested
 * query it finds through any other type rather than leave it joined to the wrong level. It finds
 * them through {@code visit}, and looks inside Lucene's {@code ToParentBlockJoinQuery} and {@code
 * ToChildBlockJoinQuery} itself, since those visit as leaves. Lucene's {@code
 * ParentChildrenBlockJoinQuery} also visits as a leaf and gives no access to its child query, so
 * it is refused outright; it has no use inside a nested query. A query whose {@code visit} hides
 * its subqueries cannot be checked at all, the ones Lucene's {@code JoinUtil} builds among them. A
 * nested query inside one keeps its own binding: joined to the roots, it matches no document at
 * the enclosing level, whose path filter ({@link #childLevelQuery()}) excludes roots. Under a
 * positive clause that finds nothing. Under MUST_NOT it excludes nothing, so the enclosing query
 * matches as if that condition were absent: WRONG documents, with no error. Keep nested queries
 * out of such wrappers.
 *
 * <p>INNER HITS. A nested query may carry an inner-hits request ({@link #getInnerHits()}), which
 * changes nothing about what it matches. {@link #innerHitsOf(Query)} finds the requests in a
 * query, arranged as their hits nest, and gives each the query its hits must match; scriptum.core's
 * {@code search} runs those under each hit.
 */
public final class NestedQuery extends Query {

  private static final String PATH_FIELD = BranchIndexWriter.NESTED_PATH_FIELD;

  /**
   * Every document that is not a nested child. {@code PrefixQuery} on the empty prefix matches any
   * indexed value; {@code FieldExistsQuery} cannot stand in, since it reads doc values or norms, a
   * StringField has neither, and it throws.
   */
  private static final Query ROOTS_QUERY =
      new BooleanQuery.Builder()
          .add(new MatchAllDocsQuery(), BooleanClause.Occur.FILTER)
          .add(new PrefixQuery(new Term(PATH_FIELD, "")), BooleanClause.Occur.MUST_NOT)
          .build();

  /** The roots' parents filter: the documents on no path, {@link #ROOTS_QUERY}'s as a bitset. */
  private static final PathFilter ROOTS_FILTER = new PathFilter(null);

  /**
   * The parents bitsets of every open segment: its roots, and its documents on each path that has
   * any there. The cache behind {@link #rootsFilter()} and every {@link #parentFilter(String)}.
   *
   * <p>KEYED BY SEGMENT, NOT BY READER CORE. Lucene caches per core, and every fork, store snapshot
   * and newly opened reader opens cores of its own over the same immutable segments, so a cache per
   * core computed the same bitsets again for each: measured over 2.2M documents, 7 to 11 ms on each
   * fork's first nested query, and maxDoc/8 bytes of roots bitset per segment per open fork. Here
   * a {@code SegmentReader}'s bitsets are keyed by its segment's id ({@code SegmentInfo.getId()},
   * 16 random bytes given when the segment is written), and every reader of the segment shares one
   * copy.
   *
   * <p>WHY EVERY READER OF A SEGMENT MAY SHARE THEM. They are computed over every document, deleted
   * ones included, from the postings of {@link BranchIndexWriter#NESTED_PATH_FIELD}, and postings
   * never change once a segment is written: deletes and doc-values updates are generations of
   * their own. So the bitsets are a function of the segment alone, whatever its live documents on
   * one branch or another. A fork shares the segment's files, a konserve blob and {@code
   * addIndexes} of a Directory copy them byte for byte, id included, and Lucene opens a segment's
   * files only when their headers carry its id.
   *
   * <p>ANY OTHER LEAF IS CACHED PER CORE, as Lucene would: a {@code FilterLeafReader} or {@code
   * ParallelLeafReader} may change which documents and postings it shows, so it is never unwrapped
   * to the segment beneath. A leaf without a core cache key is not cached at all.
   *
   * <p>AN ENTRY LIVES WHILE AN OPEN CORE USES IT. Each entry holds the cores that have read it, a
   * core's closed listener takes that core out, and the entry goes with its last core. A path with
   * no documents in a segment is never stored. So this holds the open segments' bitsets for the
   * paths they have, once each, and nothing for the rest; {@link #cachedSegments()} and its
   * siblings show it.
   */
  private static final Map<Object, SegmentBitSets> BITSETS = new ConcurrentHashMap<>();

  /** The key of the roots' bitset in a {@link SegmentBitSets}: the empty string, no valid path. */
  private static final String ROOTS = "";

  private final String path;
  private final Query childQuery;
  private final ScoreMode scoreMode;
  private final String parentPath;
  private final Object innerHits;
  private final Query childLevelQuery;

  /**
   * A nested query joined to the roots, as at top level. Nested queries in {@code childQuery} are
   * bound to {@code path}; see {@link #NestedQuery(String, Query, ScoreMode, String, Object)}.
   */
  public NestedQuery(String path, Query childQuery, ScoreMode scoreMode) {
    this(path, childQuery, scoreMode, null, null);
  }

  /**
   * A nested query joined to the documents on {@code parentPath}, or to the roots when it is null.
   *
   * <p>Every nested query {@code childQuery} contains directly (through boolean, boost,
   * constant-score and dis-max queries, not through another nested query) is rebound to {@code
   * path}, and its own path must be under {@code path}: {@code "a.b"} is under {@code "a"}, {@code
   * "ab"} is not. An enclosing NestedQuery overrides {@code parentPath} in the same way.
   *
   * @param path the children's path; dot-joined, non-empty field names
   * @param childQuery what a child must match, over its full field names ({@code
   *     "comments.author"})
   * @param scoreMode how matching children's scores become the parent's
   * @param parentPath the parents' path, which {@code path} must be under; null for the roots
   * @param innerHits null for none; otherwise an inner-hits request, which scriptum.core reads:
   *     {@code Boolean.TRUE}, or a Clojure map with the keyword keys {@code :name}, {@code :size}
   *     and {@code :fields}, as scriptum.core's {@code nested-query} builds it. A {@code
   *     java.util.Map} is refused when a search reads it. Opaque to this class: carried through
   *     binding, compared by equals
   * @throws IllegalArgumentException if a path is malformed, {@code parentPath} is not above {@code
   *     path}, or a contained nested query is not under {@code path} or cannot be bound
   */
  public NestedQuery(
      String path, Query childQuery, ScoreMode scoreMode, String parentPath, Object innerHits) {
    this(
        checkPath(path),
        bindChildren(path, Objects.requireNonNull(childQuery, "childQuery")),
        Objects.requireNonNull(scoreMode, "scoreMode"),
        checkParent(path, parentPath),
        innerHits,
        null);
  }

  /** For a {@code childQuery} already bound to {@code path}; validates nothing. */
  private NestedQuery(
      String path,
      Query childQuery,
      ScoreMode scoreMode,
      String parentPath,
      Object innerHits,
      Void bound) {
    this.path = path;
    this.childQuery = childQuery;
    this.scoreMode = scoreMode;
    this.parentPath = parentPath;
    this.innerHits = innerHits;
    // ToParentBlockJoinQuery requires that its child query never match a parent. The path filter
    // guarantees it whatever childQuery is, and keeps a query on one path off another's children.
    this.childLevelQuery =
        new BooleanQuery.Builder()
            .add(childQuery, BooleanClause.Occur.MUST)
            .add(new TermQuery(new Term(PATH_FIELD, path)), BooleanClause.Occur.FILTER)
            .build();
  }

  /**
   * Matches every document that is not a nested child, i.e. every root. scriptum.core's {@code
   * roots-query}.
   */
  public static Query rootsQuery() {
    return ROOTS_QUERY;
  }

  /**
   * The parents filter for the roots: one shared instance. scriptum.core's {@code roots-bitset}.
   * Never null for a segment: one without nested documents is all roots. Its bitsets are shared by
   * every reader of a segment; see {@link #BITSETS}.
   */
  public static BitSetProducer rootsFilter() {
    return ROOTS_FILTER;
  }

  /**
   * The parents filter for the documents on {@code parentPath}, or {@link #rootsFilter()} when it
   * is null. Equal for equal paths, so queries and sorts built on it are equal too. Whichever
   * instance asks, and through whichever reader of the segment, a segment's bitset for a path is
   * computed once, and dropped when the last core reading the segment closes. Null for a segment
   * with no document on the path.
   *
   * @throws IllegalArgumentException if {@code parentPath} is malformed
   */
  public static BitSetProducer parentFilter(String parentPath) {
    return parentPath == null ? ROOTS_FILTER : new PathFilter(checkPath(parentPath));
  }

  /**
   * DIAGNOSTICS: how many entries {@link #BITSETS} holds now, one per segment that an open reader
   * has asked for a parents bitset, plus one per core of such a leaf that is not a {@code
   * SegmentReader}. Back where it was once every reader opened since is closed.
   */
  public static int cachedSegments() {
    return BITSETS.size();
  }

  /**
   * DIAGNOSTICS: the ids of the segments whose parents bitsets are cached now, as Lucene's {@code
   * StringHelper.idToString} writes a {@code SegmentInfo} id.
   */
  public static Set<String> cachedSegmentIds() {
    Set<String> ids = new HashSet<>();
    for (Object key : BITSETS.keySet()) {
      if (key instanceof BytesRef id) {
        ids.add(StringHelper.idToString(BytesRef.deepCopyOf(id).bytes));
      }
    }
    return ids;
  }

  /** DIAGNOSTICS: the heap the cached parents bitsets take, by their {@code ramBytesUsed}. */
  public static long cachedBitSetBytes() {
    long bytes = 0;
    for (SegmentBitSets entry : BITSETS.values()) {
      for (BitSet bits : entry.byPath.values()) {
        bytes += bits.ramBytesUsed();
      }
    }
    return bytes;
  }

  /**
   * The documents on one path, or on none, the roots, when it is null: the parents filter of a join
   * to that level. Its bitsets live in {@link #BITSETS}. Like a {@code QueryBitSetProducer}, it
   * reads every document, deleted ones included, so a block's range stays its own until a merge
   * drops it.
   */
  private static final class PathFilter implements BitSetProducer {
    private final String path;

    PathFilter(String path) {
      this.path = path;
    }

    @Override
    public BitSet getBitSet(LeafReaderContext context) throws IOException {
      LeafReader reader = context.reader();
      SegmentBitSets cached = SegmentBitSets.of(reader);
      String key = path == null ? ROOTS : path;
      BitSet bits = cached == null ? null : cached.byPath.get(key);
      if (bits == null) {
        bits = path == null ? rootsOf(reader) : documentsOn(reader, path);
        if (bits != null && cached != null) {
          BitSet raced = cached.byPath.putIfAbsent(key, bits);
          bits = raced == null ? bits : raced;
        }
      }
      return bits;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof PathFilter that && Objects.equals(path, that.path);
    }

    @Override
    public int hashCode() {
      return 31 * PathFilter.class.hashCode() + Objects.hashCode(path);
    }

    @Override
    public String toString() {
      return "PathFilter(" + PATH_FIELD + ":" + (path == null ? "<roots>" : path) + ")";
    }
  }

  /**
   * The documents of {@code reader} on no path, as {@link #rootsQuery()} finds them: the complement
   * of every {@link BranchIndexWriter#NESTED_PATH_FIELD} term's postings, so all of a segment
   * without the field.
   */
  private static BitSet rootsOf(LeafReader reader) throws IOException {
    int maxDoc = reader.maxDoc();
    FixedBitSet roots = new FixedBitSet(maxDoc);
    Terms terms = reader.terms(PATH_FIELD);
    if (terms != null) {
      TermsEnum termsEnum = terms.iterator();
      PostingsEnum postings = null;
      while (termsEnum.next() != null) {
        postings = termsEnum.postings(postings, PostingsEnum.NONE);
        roots.or(postings);
      }
    }
    roots.flip(0, maxDoc);
    return roots;
  }

  /**
   * The documents of {@code reader} on {@code path}; null when it has none, the cheap case left
   * uncached.
   */
  private static BitSet documentsOn(LeafReader reader, String path) throws IOException {
    Terms terms = reader.terms(PATH_FIELD);
    if (terms == null) {
      return null;
    }
    TermsEnum termsEnum = terms.iterator();
    if (!termsEnum.seekExact(new BytesRef(path))) {
      return null;
    }
    return BitSet.of(termsEnum.postings(null, PostingsEnum.NONE), reader.maxDoc());
  }

  /** One {@link #BITSETS} entry: a segment's parents bitsets, and the open cores that use them. */
  private static final class SegmentBitSets {
    /** By path, the roots' under {@link #ROOTS}. */
    final Map<String, BitSet> byPath = new ConcurrentHashMap<>();

    /** By identity, as a CacheKey compares. Changed only under the {@link #BITSETS} lock. */
    final Set<IndexReader.CacheKey> cores = ConcurrentHashMap.newKeySet();

    /**
     * The entry {@code reader}'s bitsets live in, joined by its core on first use; null when they
     * cannot be cached, because the reader has no core cache key or is already closed.
     *
     * <p>THE READER IS HELD OPEN WHILE ITS CORE JOINS, so that the core cannot close before its
     * closed listener is in place: a core runs only the listeners it has when it closes, and one
     * added later never runs, which would keep the entry, and its bitsets, for good. The listener
     * is added OUTSIDE the cache's lock: a core runs its listeners under the lock of its listener
     * set, and the listener takes the cache's lock, so adding it inside would let a closing core
     * deadlock against a search.
     */
    static SegmentBitSets of(LeafReader reader) throws IOException {
      IndexReader.CacheHelper core = reader.getCoreCacheHelper();
      if (core == null) {
        return null;
      }
      IndexReader.CacheKey coreKey = core.getKey();
      Object key =
          reader instanceof SegmentReader segment
              ? new BytesRef(segment.getSegmentInfo().info.getId())
              : coreKey;
      SegmentBitSets entry = BITSETS.get(key);
      if (entry != null && entry.cores.contains(coreKey)) {
        return entry;
      }
      if (!reader.tryIncRef()) {
        return null;
      }
      try {
        boolean joined;
        synchronized (BITSETS) {
          entry = BITSETS.computeIfAbsent(key, k -> new SegmentBitSets());
          joined = entry.cores.add(coreKey);
        }
        if (joined) {
          core.addClosedListener(closed -> release(key, closed));
        }
        return entry;
      } finally {
        reader.decRef();
      }
    }

    /** Takes closed {@code core} out of {@code key}'s entry, and the entry out when it was last. */
    private static void release(Object key, IndexReader.CacheKey core) {
      synchronized (BITSETS) {
        SegmentBitSets entry = BITSETS.get(key);
        if (entry != null && entry.cores.remove(core) && entry.cores.isEmpty()) {
          BITSETS.remove(key);
        }
      }
    }
  }

  /** Whether {@code path} is one or more non-empty field names joined by dots. */
  public static boolean isValidPath(String path) {
    if (path == null || path.isEmpty()) {
      return false;
    }
    for (String segment : path.split("\\.", -1)) {
      if (segment.isEmpty()) {
        return false;
      }
    }
    return true;
  }

  private static String checkPath(String path) {
    if (!isValidPath(path)) {
      throw new IllegalArgumentException(
          "nested path must be non-empty field names joined by '.', got: \"" + path + "\"");
    }
    return path;
  }

  private static String checkParent(String path, String parentPath) {
    if (parentPath != null && !(isValidPath(parentPath) && isUnder(path, parentPath))) {
      throw new IllegalArgumentException(
          "nested path \"" + path + "\" is not under parent path \"" + parentPath + "\"");
    }
    return parentPath;
  }

  /** Whether {@code path} is strictly below {@code ancestor}: "a.b" is under "a", "ab" is not. */
  private static boolean isUnder(String path, String ancestor) {
    return path.length() > ancestor.length() + 1
        && path.startsWith(ancestor)
        && path.charAt(ancestor.length()) == '.';
  }

  /**
   * {@code query} with every nested query it directly contains joined to {@code path}.
   *
   * <p>Rebuilds only what changes and returns {@code query} itself when nothing does. Does not
   * descend into a nested query: its own children were bound to its path when it was built, and
   * rebinding it changes only its parent path.
   */
  private static Query bindChildren(String path, Query query) {
    if (query instanceof NestedQuery nested) {
      return nested.boundTo(path);
    }
    if (query instanceof BooleanQuery bool) {
      BooleanQuery.Builder builder =
          new BooleanQuery.Builder()
              .setMinimumNumberShouldMatch(bool.getMinimumNumberShouldMatch());
      boolean changed = false;
      for (BooleanClause clause : bool.clauses()) {
        Query bound = bindChildren(path, clause.query());
        changed |= bound != clause.query();
        builder.add(bound, clause.occur());
      }
      return changed ? builder.build() : bool;
    }
    if (query instanceof BoostQuery boost) {
      Query bound = bindChildren(path, boost.getQuery());
      return bound == boost.getQuery() ? boost : new BoostQuery(bound, boost.getBoost());
    }
    if (query instanceof ConstantScoreQuery constant) {
      Query bound = bindChildren(path, constant.getQuery());
      return bound == constant.getQuery() ? constant : new ConstantScoreQuery(bound);
    }
    if (query instanceof DisjunctionMaxQuery disMax) {
      List<Query> disjuncts = new ArrayList<>();
      boolean changed = false;
      for (Query disjunct : disMax.getDisjuncts()) {
        Query bound = bindChildren(path, disjunct);
        changed |= bound != disjunct;
        disjuncts.add(bound);
      }
      return changed
          ? new DisjunctionMaxQuery(disjuncts, disMax.getTieBreakerMultiplier())
          : disMax;
    }
    NestedFinder finder = new NestedFinder();
    query.visit(finder);
    if (finder.hiding != null) {
      throw new IllegalArgumentException(
          "a ParentChildrenBlockJoinQuery inside the nested query on \""
              + path
              + "\" hides its child query from binding, which cannot tell whether a nested query"
              + " in it should join to \""
              + path
              + "\"; it has no use inside a nested query: "
              + finder.hiding);
    }
    if (finder.found) {
      throw new IllegalArgumentException(
          "a nested query inside the nested query on \""
              + path
              + "\" is wrapped in "
              + query.getClass().getName()
              + ", which binding cannot see through; wrap it in a boolean, boost, constant-score"
              + " or dis-max query instead: "
              + query);
    }
    return query;
  }

  /** This query joined to the documents on {@code newParentPath}. */
  private NestedQuery boundTo(String newParentPath) {
    if (!isUnder(path, newParentPath)) {
      throw new IllegalArgumentException(
          "the nested query on \""
              + path
              + "\" is inside the nested query on \""
              + newParentPath
              + "\", so its path must start with \""
              + newParentPath
              + ".\"");
    }
    if (newParentPath.equals(parentPath)) {
      return this;
    }
    return new NestedQuery(path, childQuery, scoreMode, newParentPath, innerHits, null);
  }

  /**
   * Finds a NestedQuery anywhere under the visited query, and a ParentChildrenBlockJoinQuery, which
   * could hide one.
   *
   * <p>Overrides two defaults that would hide one: {@code getSubVisitor} normally skips MUST_NOT
   * clauses, and a nested query is bound the same under one; and Lucene's block-join queries only
   * report themselves as leaves, so their inner query is visited here explicitly where they expose
   * it.
   */
  private static final class NestedFinder extends QueryVisitor {
    boolean found;
    Query hiding;

    @Override
    public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
      if (parent instanceof NestedQuery) {
        found = true;
      }
      return this;
    }

    @Override
    public void visitLeaf(Query query) {
      if (query instanceof NestedQuery) {
        found = true;
      } else if (query instanceof ToParentBlockJoinQuery join) {
        join.getChildQuery().visit(this);
      } else if (query instanceof ToChildBlockJoinQuery join) {
        join.getParentQuery().visit(this);
      } else if (query instanceof ParentChildrenBlockJoinQuery) {
        hiding = query;
      }
    }
  }

  /**
   * Whether every document {@code query} matches is PROVABLY a root, so that filtering it to {@link
   * #rootsQuery()} changes nothing: not which documents match, nor their scores, nor their order.
   * scriptum.core's {@code search} adds that filter on an index holding nested documents only when
   * this is false, because the filter is not free: on a nested query it can cost several times what
   * the query does.
   *
   * <p>A PROOF, NEVER A GUESS. False means only that none was found, and costs no more than the
   * filter. It holds for
   *
   * <ul>
   *   <li>a nested query joined to the roots ({@link #getParentPath()} null): its block join
   *       matches only documents of {@link #rootsFilter()}, which are {@link #rootsQuery()}'s
   *       matches. One joined to a path matches that path's objects, which are children;
   *   <li>{@link #rootsQuery()}, or a query equal to it;
   *   <li>a boolean query with a MUST or FILTER clause it holds for, since every match matches that
   *       clause. Or one each of whose matches must match a SHOULD clause it holds for: a match
   *       matches at least m SHOULD clauses, m being the minimum number that should match, or 1 when
   *       that is 0 and no clause is MUST or FILTER, so if fewer than m of them are unproven, one it
   *       matches is proven. MUST_NOT clauses add no document. A boolean query without a positive
   *       clause matches nothing and is not proven;
   *   <li>a boost or constant-score query around one it holds for, and a dis-max query with
   *       disjuncts that it holds for, all of them.
   * </ul>
   *
   * <p>These are the types binding walks, whose matches follow from their clauses alone. Nothing
   * else is proven, Lucene's {@code ToParentBlockJoinQuery} included: it does not show its parents
   * filter, and joined to a path's objects it returns children.
   */
  public static boolean matchesOnlyRoots(Query query) {
    if (query instanceof NestedQuery nested) {
      return nested.parentPath == null;
    }
    if (ROOTS_QUERY.equals(query)) {
      return true;
    }
    if (query instanceof BooleanQuery bool) {
      boolean required = false;
      int should = 0;
      int unprovenShould = 0;
      for (BooleanClause clause : bool.clauses()) {
        switch (clause.occur()) {
          case MUST, FILTER -> {
            if (matchesOnlyRoots(clause.query())) {
              return true;
            }
            required = true;
          }
          case SHOULD -> {
            should++;
            if (!matchesOnlyRoots(clause.query())) {
              unprovenShould++;
            }
          }
          case MUST_NOT -> {}
        }
      }
      int minShould = bool.getMinimumNumberShouldMatch();
      int mustMatch = required ? minShould : Math.max(1, minShould);
      return should > 0 && unprovenShould < mustMatch;
    }
    if (query instanceof BoostQuery boost) {
      return matchesOnlyRoots(boost.getQuery());
    }
    if (query instanceof ConstantScoreQuery constant) {
      return matchesOnlyRoots(constant.getQuery());
    }
    if (query instanceof DisjunctionMaxQuery disMax) {
      return !disMax.getDisjuncts().isEmpty()
          && disMax.getDisjuncts().stream().allMatch(NestedQuery::matchesOnlyRoots);
    }
    return false;
  }

  /** The children's path. */
  public String getPath() {
    return path;
  }

  /** What a child must match, with its own nested queries bound to {@link #getPath()}. */
  public Query getChildQuery() {
    return childQuery;
  }

  /** How matching children's scores become the parent's. */
  public ScoreMode getScoreMode() {
    return scoreMode;
  }

  /** The parents' path, or null when the parents are the roots. */
  public String getParentPath() {
    return parentPath;
  }

  /**
   * The inner-hits request, or null for none. Opaque here; carried through binding and part of
   * equality.
   */
  public Object getInnerHits() {
    return innerHits;
  }

  /**
   * The child side of the join: {@link #getChildQuery()} restricted to documents on {@link
   * #getPath()}.
   */
  public Query childLevelQuery() {
    return childLevelQuery;
  }

  /**
   * The nested queries in {@code query} that request inner hits, as a tree in which each node's
   * children are the requests whose hits nest under ITS hits.
   *
   * <p>A request's hits nest under its nearest enclosing nested query that also requests inner
   * hits, as in ES, and under the top-level hit when none does. A nested query in between that
   * requests none is not a level of the tree; it still constrains the hits below it, see {@link
   * InnerHitsNode#getHitsQuery()}.
   *
   * <p>Found through {@link Query#visit}, so through any query that visits its subqueries, but not
   * under a MUST_NOT clause, as in ES: a hit matches there for want of such children, so it has
   * none to show. Not inside Lucene's own block-join queries either, which visit as leaves.
   */
  public static List<InnerHitsNode> innerHitsOf(Query query) {
    List<InnerHitsNode> found = new ArrayList<>();
    query.visit(new InnerHitsFinder(found, List.of()));
    return Collections.unmodifiableList(found);
  }

  /** One inner-hits request in a query, as {@link #innerHitsOf(Query)} finds it. */
  public static final class InnerHitsNode {
    private final NestedQuery query;
    private final Query hitsQuery;
    private final List<InnerHitsNode> children = new ArrayList<>();

    private InnerHitsNode(NestedQuery query, Query hitsQuery) {
      this.query = query;
      this.hitsQuery = hitsQuery;
    }

    /** The nested query carrying the request, bound as it is in the enclosing query. */
    public NestedQuery getQuery() {
      return query;
    }

    /**
     * What a document under the enclosing hit must match to be one of this request's hits: its
     * nested query's {@link NestedQuery#childLevelQuery()}, scored as that alone.
     *
     * <p>A nested query between this one and the enclosing hit's level that requests no inner hits
     * adds a filter: the hit's ancestor on that query's path must match that query's child level,
     * since only through such an ancestor did the enclosing hit match. A block join over the
     * documents on that path finds the ancestor, by the same post-order argument as the join
     * itself.
     */
    public Query getHitsQuery() {
      return hitsQuery;
    }

    /** The requests whose hits nest under this one's, in the order the query visits them. */
    public List<InnerHitsNode> getChildren() {
      return Collections.unmodifiableList(children);
    }
  }

  /**
   * Collects inner-hits requests into {@code found}, the enclosing request's children or the top
   * level, remembering in {@code between} the nested queries passed through since that level.
   */
  private static final class InnerHitsFinder extends QueryVisitor {
    private final List<InnerHitsNode> found;
    private final List<NestedQuery> between;

    InnerHitsFinder(List<InnerHitsNode> found, List<NestedQuery> between) {
      this.found = found;
      this.between = between;
    }

    @Override
    public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
      if (occur == BooleanClause.Occur.MUST_NOT) {
        return QueryVisitor.EMPTY_VISITOR;
      }
      if (!(parent instanceof NestedQuery nested)) {
        return this;
      }
      if (nested.innerHits == null) {
        List<NestedQuery> deeper = new ArrayList<>(between);
        deeper.add(nested);
        return new InnerHitsFinder(found, deeper);
      }
      Query hitsQuery = nested.childLevelQuery;
      if (!between.isEmpty()) {
        BooleanQuery.Builder builder =
            new BooleanQuery.Builder().add(nested.childLevelQuery, BooleanClause.Occur.MUST);
        for (NestedQuery level : between) {
          builder.add(
              new ToChildBlockJoinQuery(level.childLevelQuery, parentFilter(level.path)),
              BooleanClause.Occur.FILTER);
        }
        hitsQuery = builder.build();
      }
      InnerHitsNode node = new InnerHitsNode(nested, hitsQuery);
      found.add(node);
      return new InnerHitsFinder(node.children, List.of());
    }
  }

  /** The block join this stands for, now that its parents are fixed. */
  @Override
  public Query rewrite(IndexSearcher searcher) {
    return new ToParentBlockJoinQuery(childLevelQuery, parentFilter(parentPath), scoreMode);
  }

  @Override
  public void visit(QueryVisitor visitor) {
    childQuery.visit(visitor.getSubVisitor(BooleanClause.Occur.MUST, this));
  }

  @Override
  public String toString(String field) {
    StringBuilder sb =
        new StringBuilder("nested(")
            .append(path)
            .append(" -> ")
            .append(parentPath == null ? "<roots>" : parentPath)
            .append(", ")
            .append(childQuery.toString(field))
            .append(", score_mode=")
            .append(scoreMode);
    if (innerHits != null) {
      sb.append(", inner_hits=").append(innerHits);
    }
    return sb.append(')').toString();
  }

  @Override
  public boolean equals(Object other) {
    return sameClassAs(other) && equalsTo(getClass().cast(other));
  }

  private boolean equalsTo(NestedQuery other) {
    return path.equals(other.path)
        && childQuery.equals(other.childQuery)
        && scoreMode == other.scoreMode
        && Objects.equals(parentPath, other.parentPath)
        && Objects.equals(innerHits, other.innerHits);
  }

  @Override
  public int hashCode() {
    return 31 * classHash() + Objects.hash(path, childQuery, scoreMode, parentPath, innerHits);
  }
}
