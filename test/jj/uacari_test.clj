(ns jj.uacari-test
  "What the client does when S3 misbehaves, against a scripted server. That S3
   accepts its requests is `integration/`'s and `sigv4-test`'s business."
  (:require [clojure.pprint :as pprint]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jj.uacari :as uacari])
  (:import (clojure.lang ExceptionInfo)
           (com.sun.net.httpserver HttpExchange HttpHandler HttpServer)
           (java.io ByteArrayInputStream File)
           (java.net InetSocketAddress ServerSocket)
           (java.nio.file Files Path)
           (java.nio.file.attribute FileAttribute)
           (java.time Instant)
           (java.util.concurrent Executors)))

(defn- respond [^HttpExchange exchange {:keys [status headers body declared-length delay-ms]}]
  (let [data (.getBytes (str body))]
    (when delay-ms (Thread/sleep (long delay-ms)))
    (doseq [[header value] headers]
      (.set (.getResponseHeaders exchange) header value))
    (.sendResponseHeaders exchange status (cond declared-length (long declared-length)
                                                (zero? (alength data)) -1
                                                :else (alength data)))
    (when (pos? (alength data)) (.write (.getResponseBody exchange) data))
    (.close exchange)))

(defn- with-script
  "Runs `test-fn` with a bucket whose server answers `responses` in turn, and
   returns [what it returned, the requests seen as \"METHOD uri body\"]."
  [responses options test-fn]
  (let [remaining (atom responses)
        seen      (atom [])
        server    (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        threads   (Executors/newCachedThreadPool)]
    (.setExecutor server threads)
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (let [body (slurp (.getRequestBody exchange))]
                          (swap! seen conj (str/trim (str (.getRequestMethod exchange) " "
                                                          (.getRequestURI exchange) " " body)))
                          (respond exchange (ffirst (swap-vals! remaining rest)))))))
    (.start server)
    (try
      [(test-fn (uacari/bucket (merge {:endpoint          (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                       :region            "us-east-1" :bucket "movies"
                                       :access-key-id     "key" :secret-access-key "TOP-SECRET"}
                                      options)))
       @seen]
      (finally
        (.stop server 0)
        (.shutdownNow threads)))))

(defn- error-data [action]
  (try (action) (catch ExceptionInfo error (ex-data error))))

(defn- temp-dir ^Path []
  (Files/createTempDirectory "uacari" (make-array FileAttribute 0)))

(defn- file-names [^Path dir]
  (mapv (fn [^File file] (.getName file)) (.listFiles (.toFile dir))))

(def ^:private no-such-key
  {:status 404 :body "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>"})

(deftest a-missing-object-is-nil
  (is (= [nil ["GET /movies/a.txt"]]
         (with-script [no-such-key] {} #(uacari/get-object % "a.txt")))))

(deftest any-other-refusal-throws
  (testing "a missing bucket is not a missing object"
    (is (= {:type :jj.uacari/error :status 404 :code "NoSuchBucket" :message nil}
           (first (with-script [{:status 404 :body "<Error><Code>NoSuchBucket</Code></Error>"}] {}
                               (fn [bucket] (error-data #(uacari/get-object bucket "a.txt"))))))))
  (testing "nor is a proxy's 404"
    (is (= {:type :jj.uacari/error :status 404 :code nil :message "<html>not here"}
           (first (with-script [{:status 404 :body "<html>not here"}] {}
                               (fn [bucket] (error-data #(uacari/get-object bucket "a.txt"))))))))
  (testing "a 403 is not retried"
    (is (= [{:type :jj.uacari/error :status 403 :code nil :message nil} ["HEAD /movies/a.txt"]]
           (with-script [{:status 403}] {}
                        (fn [bucket] (error-data #(uacari/head-object bucket "a.txt"))))))))

(deftest headers-are-sent-as-given
  (let [received (promise)
        server   (doto (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
                   (.createContext "/" (reify HttpHandler
                                         (handle [_ exchange]
                                           (deliver received (into {} (.getRequestHeaders exchange)))
                                           (respond exchange {:status 206 :body "aba"}))))
                   (.start))]
    (try
      (is (= "aba" (slurp (:body (uacari/get-object
                                   (uacari/bucket {:endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                                   :region "r" :bucket "b" :access-key-id "k" :secret-access-key "s"
                                                   :session-token "temporary"})
                                   "a" {:headers {:range "bytes=1-3" "x-amz-meta-note" "two  spaces"}})))))
      (is (= {"Range" ["bytes=1-3"] "X-amz-meta-note" ["two  spaces"] "X-amz-security-token" ["temporary"]}
             (select-keys @received ["Range" "X-amz-meta-note" "X-amz-security-token"])))
      (finally (.stop server 0)))))

(deftest a-chunked-body-with-a-content-length-is-refused
  (let [raw (.getBytes "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n")]
    (with-open [listener (ServerSocket. 0)]
      (let [answering (future (with-open [socket (.accept listener)]
                                (.read (.getInputStream socket) (byte-array 8192))
                                (.write (.getOutputStream socket) raw)
                                (.flush (.getOutputStream socket))
                                (.read (.getInputStream socket))))]
        (is (= {:type :jj.uacari/error :status 200 :code nil :message nil}
               (error-data #(uacari/get-object
                              (uacari/bucket {:endpoint (str "http://127.0.0.1:" (.getLocalPort listener))
                                              :region "r" :bucket "b" :access-key-id "k" :secret-access-key "s"})
                              "a"))))
        (deref answering 5000 nil)))))

(deftest a-busy-server-is-asked-again
  (is (= ["hello" ["GET /movies/a.txt" "GET /movies/a.txt" "GET /movies/a.txt"]]
         (with-script [{:status 503} {:status 500 :body "x"} {:status 200 :body "hello"}] {}
                      #(slurp (:body (uacari/get-object % "a.txt")))))))

(deftest it-gives-up-after-max-attempts
  (is (= [{:type :jj.uacari/error :status 503 :code nil :message nil} ["GET /movies/a.txt" "GET /movies/a.txt"]]
         (with-script [{:status 503} {:status 503} {:status 200}] {:max-attempts 2}
                      (fn [bucket] (error-data #(uacari/get-object bucket "a.txt")))))))

(deftest a-body-that-can-be-reread-is-sent-again
  (is (= ["abc" ["PUT /movies/a.txt hello" "PUT /movies/a.txt hello"]]
         (with-script [{:status 503} {:status 200 :headers {"ETag" "\"abc\""}}] {}
                      #(uacari/put-object! % "a.txt" "hello")))))

(deftest a-stream-is-sent-once
  (is (= [503 ["PUT /movies/a.txt hello"]]
         (with-script [{:status 503} {:status 200}] {}
                      (fn [bucket]
                        (:status (error-data #(uacari/put-object! bucket "a.txt"
                                                                  (ByteArrayInputStream. (.getBytes "hello"))
                                                                  {:content-length 5}))))))))

(deftest a-stream-shorter-than-it-claims-fails
  (is (= :jj.uacari/io-error
         (first (with-script [{:status 200}] {}
                             (fn [bucket]
                               (:type (error-data #(uacari/put-object! bucket "a.txt"
                                                                       (ByteArrayInputStream. (.getBytes "hello"))
                                                                       {:content-length 9})))))))))

(deftest a-response-that-never-begins-times-out
  (is (= {:type :jj.uacari/io-error}
         (first (with-script [{:status 200 :delay-ms 3000}] {:timeout-ms 200 :max-attempts 1}
                             (fn [bucket] (error-data #(uacari/get-object bucket "a.txt"))))))))

(deftest a-download-cut-short-is-started-over
  (let [dir (temp-dir)]
    (with-script [{:status 200 :body "hel" :declared-length 5} {:status 200 :body "hello"}] {}
                 #(uacari/download! % "a.txt" (.resolve dir "a.txt")))
    (is (= ["hello" ["a.txt"]]
           [(slurp (.toFile (.resolve dir "a.txt"))) (file-names dir)]))))

(deftest a-failed-download-leaves-the-old-file
  (let [dir    (temp-dir)
        target (.toFile (.resolve dir "a.txt"))]
    (spit target "old")
    (is (= :jj.uacari/io-error
           (first (with-script [{:status 200 :body "hel" :declared-length 5}] {:max-attempts 1}
                               (fn [bucket] (:type (error-data #(uacari/download! bucket "a.txt" target))))))))
    (with-script [no-such-key] {} #(uacari/download! % "a.txt" target))
    (is (= ["old" ["a.txt"]] [(slurp target) (file-names dir)]))))

(deftest a-listing-follows-its-pages-only-as-far-as-needed
  (let [page  (fn [object-key token]
                {:status 200
                 :body   (str "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>" (some? token)
                              "</IsTruncated>" (when token (str "<NextContinuationToken>" token "</NextContinuationToken>"))
                              "<Contents><Key>" object-key "</Key><Size>3</Size><ETag>&quot;e&quot;</ETag>"
                              "<LastModified>2026-12-25T10:00:00.000Z</LastModified></Contents></ListBucketResult>")})
        first-request  "GET /movies?encoding-type=url&list-type=2&prefix=a%2F"
        second-request "GET /movies?continuation-token=t%2F1&encoding-type=url&list-type=2&prefix=a%2F"
        summary (fn [object-key]
                  (jj.uacari.xml/->ObjectSummary object-key 3 (Instant/parse "2026-12-25T10:00:00Z") "e"))]
    (is (= [[(summary "a/1 +") (summary "a/2")] [first-request second-request]]
           (with-script [(page "a/1+%2B" "t/1") (page "a/2" nil)] {}
                        #(into [] (uacari/list-objects % {:prefix "a/"})))))
    (is (= [[(summary "a/1")] [first-request]]
           (with-script [(page "a/1" "t/1")] {}
                        #(into [] (take 1) (uacari/list-objects % {:prefix "a/"})))))))

(deftest a-truncated-page-without-a-token-is-an-error
  (is (= {:type :jj.uacari/error}
         (first (with-script [{:status 200 :body "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"}] {}
                             (fn [bucket] (error-data #(into [] (uacari/list-objects bucket)))))))))

(deftest a-blank-key-never-reaches-the-bucket
  (is (= [[:refused :refused] []]
         (with-script [{:status 204} {:status 204}] {}
                      (fn [bucket]
                        (mapv (fn [object-key]
                                (try (uacari/delete-object! bucket object-key)
                                     (catch IllegalArgumentException _ :refused)))
                              ["" nil]))))))

(deftest addressing
  (let [url (fn [options]
              (first (str/split (uacari/presigned-url
                                  (uacari/bucket (merge {:region "r" :bucket "b" :access-key-id "k" :secret-access-key "s"}
                                                        options))
                                  "a b.txt")
                                #"\?")))]
    (is (= ["https://s3.example.com/b/a%20b.txt"
            "https://b.s3.example.com/a%20b.txt"
            "https://example.com/storage/s3/b/a%20b.txt"
            "http://localhost:9000/b/a%20b.txt"]
           [(url {:endpoint "https://s3.example.com:443/"})
            (url {:endpoint "https://s3.example.com" :addressing :virtual})
            (url {:endpoint "https://example.com/storage/s3"})
            (url {:endpoint "http://localhost:9000"})]))))

(deftest a-printed-bucket-keeps-its-secret
  (let [bucket (uacari/bucket {:endpoint "https://s3.example.com" :region "r" :bucket "b"
                               :access-key-id "k" :secret-access-key "TOP-SECRET"})]
    (is (= [false false]
           (mapv #(str/includes? % "TOP-SECRET")
                 [(pr-str bucket) (with-out-str (pprint/pprint bucket))])))))

(deftest any-operation-can-be-requested
  (let [[answers seen]
        (with-script [{:status 200 :body "<started/>"} {:status 200 :body "<cors/>"} {:status 204} no-such-key] {}
                     (fn [bucket]
                       [(slurp (:body (uacari/request bucket {:method :post :key "a b" :query {:uploads ""}})))
                        (slurp (:body (uacari/request bucket {:method :put :query {"cors" ""} :body "<x/>"})))
                        (uacari/delete-object! bucket "a" {:query {"versionId" "1"}})
                        (:code (error-data #(uacari/request bucket {:method :get :key "a"})))]))]
    (is (= ["<started/>" "<cors/>" nil "NoSuchKey"] answers))
    (is (= ["POST /movies/a%20b?uploads=" "PUT /movies?cors= <x/>" "DELETE /movies/a?versionId=1" "GET /movies/a"] seen)))
  (is (thrown? IllegalArgumentException (uacari/request {} {:method :put :key nil}))
      "a missing key must not turn into a request for the bucket"))
