(ns scriptum.sort-test
  "Pins `:sort` on `search` and `search-store-snapshot` over flat indexes: ES's
  `sort` for numeric fields, read from their doc values.

  The traps are Lucene's defaults. A hit without the field sorts as 0 unless a
  missing value is set, so it lands among the zeros, between the negative
  values and the positive ones. And a field sort alone leaves every :score
  NaN. So each test has values on both sides of zero, hits without one, and
  checks the scores."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [konserve.store :as kstore]
            [scriptum.core :as sc])
  (:import [clojure.lang ExceptionInfo]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:dynamic *root* nil)

(defn- rm-rf [^java.io.File f]
  (when (.isDirectory f) (run! rm-rf (.listFiles f)))
  (.delete f))

(use-fixtures :each
  (fn [t]
    (let [root (str (Files/createTempDirectory "scriptum-sort-test-"
                                               (make-array FileAttribute 0)))]
      (try (binding [*root* root] (t))
           (finally (rm-rf (io/file root)))))))

(defn- under [name] (str *root* "/" name))

(defn- store-at
  "A fresh konserve store with an identity: `create-store` with a UUID `:id`,
  since a store without one disables scriptum's GC guard."
  [path]
  (kstore/create-store {:backend :file :path path :id (random-uuid)}
                       {:sync? true}))

(def ^:private type-fields
  "The field each sortable :type is indexed under."
  {:int "int" :long "long" :float "float" :double "double"})

(def ^:private sort-encodings
  "How each :type holds a test number n: past the int range for :long, with a
  fraction for :float and :double. Each is increasing, so all order as n does."
  {:int int
   :long #(* 10000000000 (long %))
   :float #(float (+ % 0.5))
   :double #(- % 0.25)})

(def ^:private extremes
  "Each :type's [lowest highest] value: what a hit without one sorts as."
  {:int [Integer/MIN_VALUE Integer/MAX_VALUE]
   :long [Long/MIN_VALUE Long/MAX_VALUE]
   :float [Float/NEGATIVE_INFINITY Float/POSITIVE_INFINITY]
   :double [Double/NEGATIVE_INFINITY Double/POSITIVE_INFINITY]})

(def ^:private value-classes
  {:int Integer :long Long :float Float :double Double})

(defn- typed-fields
  "A field per sortable :type holding each of `ns`, encoded for the type; none
  for no `ns`."
  [ns]
  (into {}
        (map (fn [[type fname]]
               [fname {:type type :value (mapv (sort-encodings type) ns)}]))
        type-fields))

(defn- expected-sort
  "`order`, [id n] pairs, as the [id sort-values] of a one-spec sort by `type`:
  n encoded for the type, or for :min or :max the type's extreme."
  [type order]
  (mapv (fn [[id n]]
          [id [(case n
                 :min (first (extremes type))
                 :max (peek (extremes type))
                 ((sort-encodings type) n))]])
        order))

(defn- sorted
  "[id sort-values] of each hit of :all in `w`, by `sort`."
  [w sort]
  (mapv (juxt #(get % "id") :sort-values)
        (sc/search w :all {:limit 100 :sort sort})))

(defn- check-orders
  "Every type's field in `w`, sorted with each options map of `orders`, is in
  that map's order."
  [w orders]
  (doseq [[type fname] type-fields
          [opts order] orders]
    (let [results (sc/search w :all {:limit 100 :sort [(merge {:field fname :type type} opts)]})]
      (is (= (expected-sort type order) (mapv (juxt #(get % "id") :sort-values) results))
          (pr-str type opts))
      (is (every? #(instance? (value-classes type) (first (:sort-values %))) results)
          "each value as the type reads it"))))

(def ^:private single-values
  "One value per document, or none. c's 0 is what Lucene sorts a hit without
  a value as unless told otherwise, so d and f would land beside c."
  [["a" -7] ["b" 3] ["c" 0] ["d" nil] ["e" -100] ["f" nil]])

(def ^:private single-value-orders
  "`single-values` in order, per sort options."
  {{} [["e" -100] ["a" -7] ["c" 0] ["b" 3] ["d" :max] ["f" :max]]
   {:order :desc} [["b" 3] ["c" 0] ["a" -7] ["e" -100] ["d" :min] ["f" :min]]
   {:missing :first} [["d" :min] ["f" :min] ["e" -100] ["a" -7] ["c" 0] ["b" 3]]
   {:order :desc :missing :first} [["d" :max] ["f" :max] ["b" 3] ["c" 0] ["a" -7] ["e" -100]]})

(deftest every-numeric-type-sorts
  (testing "ascending and descending, through negative values, with the hits
            that have none :last (the default) or :first in either order"
    (let [w (sc/create-index (under "idx") "main")]
      (try
        (doseq [batch (partition-all 2 single-values)]
          (doseq [[id n] batch]
            (sc/add-doc w (assoc (typed-fields (if n [n] [])) :id {:value id :type :string})))
          (sc/commit! w))
        (with-open [r (sc/snapshot w)]
          (is (< 1 (count (.leaves r))) "precondition: hits from several segments"))
        (check-orders w single-value-orders)
        (testing ":field may be a keyword, and :limit keeps the first hits"
          (is (= [["e" [-100]] ["a" [-7]]]
                 (mapv (juxt #(get % "id") :sort-values)
                       (sc/search w :all {:limit 2 :sort [{:field :int :type :int}]})))))
        (finally (sc/close! w))))))

(def ^:private multi-values
  "Several values per document, or none."
  [["n1" [-3 7]] ["n2" [2]] ["n3" []] ["n4" [-8 -1]] ["n5" [-20 5]]])

(def ^:private multi-value-orders
  "`multi-values` in order, per sort options."
  {{} [["n5" -20] ["n4" -8] ["n1" -3] ["n2" 2] ["n3" :max]]
   {:mode :max} [["n4" -1] ["n2" 2] ["n5" 5] ["n1" 7] ["n3" :max]]
   {:order :desc} [["n1" 7] ["n5" 5] ["n2" 2] ["n4" -1] ["n3" :min]]
   {:order :desc :mode :min} [["n2" 2] ["n1" -3] ["n4" -8] ["n5" -20] ["n3" :min]]
   {:missing :first} [["n3" :min] ["n5" -20] ["n4" -8] ["n1" -3] ["n2" 2]]
   {:order :desc :missing :first} [["n3" :max] ["n1" 7] ["n5" 5] ["n2" 2] ["n4" -1]]})

(defn- seed-multi-values!
  "`multi-values` in two segments, n1 and n2 in the first."
  [w]
  (let [add! #(sc/add-doc w (assoc (typed-fields (second %)) :id {:value (first %) :type :string}))]
    (run! add! (take 2 multi-values))
    (sc/commit! w)
    (run! add! (drop 2 multi-values))
    (sc/commit! w)))

(deftest a-multi-valued-field-sorts-by-its-min-or-max
  (let [w (sc/create-index (under "idx") "main")]
    (try
      (seed-multi-values! w)
      (is (not= (map first (multi-value-orders {}))
                (map first (multi-value-orders {:mode :max})))
          "precondition: :min and :max order these documents differently")
      (check-orders w multi-value-orders)
      (finally (sc/close! w)))))

(deftest sort-specs-are-checked
  (let [w (sc/create-index (under "idx") "main")
        refused (fn [re sort]
                  (is (thrown-with-msg? ExceptionInfo re (sc/search w :all {:sort sort}))
                      (pr-str sort)))]
    (try
      (seed-multi-values! w)
      (sc/add-doc w {:id {:value "t" :type :string} :body "text"})
      (sc/commit! w)
      (testing ":string and :text are refused, saying why"
        (refused #"doc values" [{:field "id" :type :string}])
        (refused #"doc values" [{:field "body" :type :text}]))
      (testing ":type is required, and must be a sortable one"
        (refused #":type is required" [{:field "int"}])
        (refused #":type is required" [{:field "int" :type :integer}]))
      (testing "ES's other modes are not supported"
        (doseq [mode [:avg :sum :median]]
          (refused #"not supported" [{:field "int" :type :int :mode mode}]))
        (refused #":mode is :min or :max" [{:field "int" :type :int :mode :first}]))
      (testing "every other malformed :sort, an unknown key included"
        (doseq [sort [:score
                      {:field "int" :type :int}
                      [:relevance]
                      ["int"]
                      [{:type :int}]
                      [{:field "" :type :int}]
                      [{:field "int" :type :int :order :up}]
                      [{:field "int" :type :int :missing :middle}]
                      [{:field "int" :type :int :missing 0}]
                      [{:field "int" :type :int :unmapped-type :long}]
                      [{:field "int" :type :int :nested {:path :comments}}]]]
          (refused #"sort" sort)))
      (testing "a field indexed otherwise than :type says is refused when searched"
        (refused #"8-byte numbers" [{:field "long" :type :int}])
        (refused #"8-byte numbers" [{:field "double" :type :float}])
        (refused #"4-byte numbers" [{:field "int" :type :long}])
        (refused #"no numeric doc values" [{:field "id" :type :long}])
        (refused #"no numeric doc values" [{:field "body" :type :int}]))
      (testing "but a field no document has is not an error: every hit lacks it"
        (is (= (set (expected-sort :int (map (fn [[id]] [id :max]) (conj multi-values ["t"]))))
               (set (sorted w [{:field "nothing" :type :int}])))))
      (finally (sc/close! w)))))

(deftest sorts-combine-with-the-score
  (let [w (sc/create-index (under "idx") "main")
        q (sc/text-query :body "lucene")
        stars [{:field "stars" :type :int}]
        ids (fn [results] (mapv #(get % "id") results))
        search (fn [sort] (sc/search w q {:limit 100 :sort sort}))]
    (try
      (doseq [[id body ns] [["t1" "lucene" [2 6]]
                            ["t2" "lucene lucene lucene" [2]]
                            ["t3" "lucene" [1]]
                            ["t4" "other" [0]]]]
        (sc/add-doc w {:id {:value id :type :string}
                       :body {:value body :type :text}
                       :stars {:value ns :type :int}}))
      (sc/commit! w)
      (let [plain (sc/search w q {:limit 100})
            score (into {} (map (juxt #(get % "id") :score)) plain)]
        (is (= ["t2" "t1" "t3"] (ids plain)) "precondition: t2 scores best")
        (is (> (score "t2") (score "t1")))
        (testing "ties on the field go to the next spec, then to the doc id"
          (is (= [["t3" [1 (score "t3")]] ["t2" [2 (score "t2")]] ["t1" [2 (score "t1")]]]
                 (mapv (juxt #(get % "id") :sort-values) (search (conj stars :score)))))
          (is (= ["t3" "t1" "t2"] (ids (search (conj stars :doc-id)))))
          (is (= ["t3" "t1" "t2"] (ids (search stars)))))
        (testing ":score is the query's score whatever the sort"
          (doseq [sort [stars (conj stars :score) [:doc-id]]]
            (is (= score (into {} (map (juxt #(get % "id") :score)) (search sort)))
                (pr-str sort))))
        (testing ":score alone is the usual order, and :doc-id index order"
          (is (= (mapv #(assoc % :sort-values [(:score %)]) plain) (search [:score])))
          (is (= ["t1" "t2" "t3"] (ids (search [:doc-id]))))
          (is (every? #(= [(:doc-id %)] (:sort-values %)) (search [:doc-id]))))
        (testing "no :sort, or an empty one, is the search as it was"
          (is (not-any? #(contains? % :sort-values) plain))
          (is (= plain (search nil) (search [])))))
      (finally (sc/close! w)))))

(deftest a-held-reader-sorts-too
  (let [w (sc/create-index (under "idx") "main")]
    (try
      (seed-multi-values! w)
      (with-open [r (sc/snapshot w)]
        (sc/add-doc w (assoc (typed-fields [-99]) :id {:value "late" :type :string}))
        (is (= (expected-sort :int (multi-value-orders {}))
               (mapv (juxt #(get % "id") :sort-values)
                     (sc/search w :all {:limit 100 :reader r :sort [{:field "int" :type :int}]})))
            "the reader's point in time, sorted")
        (is (thrown-with-msg? ExceptionInfo #"8-byte numbers"
                              (sc/search w :all {:reader r :sort [{:field "long" :type :int}]})))
        (is (= 6 (count (sc/search w :all {:limit 100})))
            "the caller's reader is left open, and the writer's own search sees the new document"))
      (finally (sc/close! w)))))

(deftest sorting-a-store-snapshot
  (let [s (store-at (under "store"))
        c (under "cache")
        w (sc/open-store-index s c "main")
        sorts [[{:field "double" :type :double}]
               [{:field "float" :type :float :order :desc :mode :min} :doc-id]
               [{:field "long" :type :long :mode :max :missing :first} :score]]]
    (try
      (seed-multi-values! w)
      (with-open [snap (sc/open-store-snapshot s c (sc/snapshot-address w))]
        (testing "search-store-snapshot sorts as search does"
          (doseq [sort sorts]
            (is (= (sc/search w :all {:limit 100 :sort sort})
                   (sc/search-store-snapshot snap :all {:limit 100 :sort sort}))
                (pr-str sort)))
          (is (= (expected-sort :double (multi-value-orders {}))
                 (mapv (juxt #(get % "id") :sort-values)
                       (sc/search-store-snapshot snap :all {:limit 100 :sort (first sorts)})))))
        (testing "and checks the specs, and the fields against the snapshot"
          (is (thrown-with-msg? ExceptionInfo #"not supported"
                                (sc/search-store-snapshot snap :all {:sort [{:field "int" :type :int
                                                                             :mode :avg}]})))
          (is (thrown-with-msg? ExceptionInfo #"8-byte numbers"
                                (sc/search-store-snapshot snap :all {:sort [{:field "long"
                                                                             :type :int}]})))))
      (finally (sc/close! w)))))
