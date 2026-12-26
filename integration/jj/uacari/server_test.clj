(ns jj.uacari.server-test
  "The client against ../s3, a separately written S3 server that verifies every
   signature and payload hash. Run with `lein test-server`."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is use-fixtures]]
            [jj.uacari :as uacari]
            [jj.potoroo.handler :as server]
            [ring.adapter.jetty :as jetty])
  (:import (clojure.lang ExceptionInfo)
           (org.eclipse.jetty.server Server)
           (java.io ByteArrayInputStream File)
           (java.net ServerSocket URI)
           (java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse HttpResponse$BodyHandlers)
           (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)
           (java.util Arrays Random)))

(def ^:dynamic *options* nil)

(defn- temp-dir ^File []
  (.toFile (Files/createTempDirectory "uacari" (make-array FileAttribute 0))))

(defn- send-to [^String url ^String method ^String body]
  (let [^HttpResponse response (.send (HttpClient/newHttpClient)
                                      (-> (HttpRequest/newBuilder (URI/create url))
                                          (.method method (HttpRequest$BodyPublishers/ofString body))
                                          (.build))
                                      (HttpResponse$BodyHandlers/ofString))]
    [(.statusCode response) (.body response)]))

(use-fixtures :each
  (fn [test-fn]
    (let [port    (with-open [socket (ServerSocket. 0)] (.getLocalPort socket))
          root    (temp-dir)
          running (jetty/run-jetty (server/make-handler {:root root :auth :sigv4 :region "eu-west-1"
                                                         :credentials {"key" "secret"}})
                                   {:port port :host "127.0.0.1" :join? false})]
      (try
        (binding [*options* {:endpoint (str "http://127.0.0.1:" port) :region "eu-west-1" :bucket "movies"
                             :access-key-id "key" :secret-access-key "secret"}]
          (let [creator (assoc (uacari/bucket *options*) :base-path "")]
            (assert (= 200 (first (send-to (uacari/presigned-url creator "movies" {:method :put}) "PUT" "")))))
          (test-fn))
        (finally
          (.stop ^Server running)
          (run! (fn [^File file] (.delete file)) (reverse (file-seq root))))))))

(deftest stores-reads-and-deletes
  (let [bucket (uacari/bucket *options*)
        etag   (uacari/put-object! bucket "a b/ė+$&=?#.txt" "labas"
                                   {:headers {:content-type "text/plain" "x-amz-meta-owner" "a  b"}})
        object (uacari/get-object bucket "a b/ė+$&=?#.txt")]
    (is (= ["labas" 5 "text/plain" etag {"owner" "a  b"}]
           [(slurp (:body object)) (:size object) (:content-type object) (:etag object) (:metadata object)]))
    (is (= (dissoc (into {} object) :body :headers)
           (dissoc (into {} (uacari/head-object bucket "a b/ė+$&=?#.txt")) :headers)))
    (uacari/delete-object! bucket "a b/ė+$&=?#.txt")
    (is (= [nil nil nil]
           [(uacari/get-object bucket "a b/ė+$&=?#.txt") (uacari/head-object bucket "a b/ė+$&=?#.txt")
            (uacari/delete-object! bucket "a b/ė+$&=?#.txt")]))))

(deftest every-kind-of-body-arrives-intact
  (let [bucket (uacari/bucket *options*)
        data   (byte-array 3000000)
        file   (File/createTempFile "uacari" ".bin")
        target (File/createTempFile "uacari" ".out")]
    (.nextBytes (Random. 7) data)
    (io/copy data file)
    (is (= {:bytes true :file true :path true :stream true}
           (into {} (map (fn [[kind body options]]
                           (uacari/put-object! bucket (name kind) body options)
                           (uacari/download! bucket (name kind) target)
                           [kind (Arrays/equals data (Files/readAllBytes (.toPath target)))]))
                 [[:bytes data {}] [:file file {}] [:path (.toPath file) {}]
                  [:stream (ByteArrayInputStream. data) {:content-length 3000000}]])))
    (.delete file)
    (.delete target)))

(deftest empty-bodies
  (let [bucket (uacari/bucket *options*)]
    (uacari/put-object! bucket "string" "")
    (uacari/put-object! bucket "stream" (ByteArrayInputStream. (byte-array 0)) {:content-length 0})
    (is (= [["stream" 0] ["string" 0]] (mapv (juxt :key :size) (uacari/list-objects bucket))))))

(deftest lists-across-pages
  (let [bucket (uacari/bucket *options*)
        stored ["a/1" "a/2 +%" "a/<&>" "b/ė" "c"]]
    (run! #(uacari/put-object! bucket % "x") stored)
    (is (= stored (mapv :key (uacari/list-objects bucket {:max-keys 2}))))
    (is (= ["a/1" "a/2 +%" "a/<&>"] (mapv :key (uacari/list-objects bucket {:prefix "a/"}))))
    (is (= ["a/" "b/"] (into [] (uacari/list-prefixes bucket ""))))))

(deftest a-presigned-url-needs-no-credentials
  (let [bucket (uacari/bucket *options*)]
    (is (= 200 (first (send-to (uacari/presigned-url bucket "up load" {:method :put}) "PUT" "sent"))))
    (is (= [200 "sent"] (send-to (uacari/presigned-url bucket "up load") "GET" "")))
    (is (= 403 (first (send-to (str (uacari/presigned-url bucket "up load") "0") "GET" ""))))))

(deftest a-wrong-secret-is-refused
  (is (= {:type :jj.uacari/error :status 403 :code "SignatureDoesNotMatch"}
         (try (uacari/get-object (uacari/bucket (assoc *options* :secret-access-key "wrong")) "a")
              (catch ExceptionInfo error (dissoc (ex-data error) :message))))))
