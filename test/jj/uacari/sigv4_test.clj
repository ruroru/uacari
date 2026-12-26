(ns jj.uacari.sigv4-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [jj.uacari.sigv4 :as sigv4])
  (:import (java.time Instant)
           (jj.uacari.sigv4 Credentials)))

;; The worked examples in AWS's S3 documentation ("Signature Calculations for
;; the Authorization Header" and "Authenticating Requests: Using Query
;; Parameters"). The expected signatures are AWS's, not computed here.
(def ^:private credentials
  (Credentials. "AKIAIOSFODNN7EXAMPLE" "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" nil))
(def ^:private now (Instant/parse "2013-05-24T00:00:00Z"))
(def ^:private empty-hash "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

(defn- signature-of [request]
  (-> (sigv4/signed-headers credentials "us-east-1"
                            (merge {:host "examplebucket.s3.amazonaws.com" :query {} :headers {}
                                    :payload-hash empty-hash}
                                   request)
                            now)
      (get "authorization")
      (str/split #"Signature=")
      (last)))

(deftest signs-a-get-with-a-range
  (is (= "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
         (signature-of {:method "GET" :path "/test.txt" :headers {:range "bytes=0-9"}}))))

(deftest signs-a-put-with-a-body
  (is (= "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
         (signature-of {:method "PUT" :path (str "/" (sigv4/encode-key "test$file.text"))
                        :headers {"Date" "Fri, 24 May 2013 00:00:00 GMT"
                                  "x-amz-storage-class" "REDUCED_REDUNDANCY"}
                        :payload-hash (sigv4/sha256-hex (.getBytes "Welcome to Amazon S3."))}))))

(deftest signs-a-listing
  (is (= "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
         (signature-of {:method "GET" :path "/" :query {:max-keys 2 "prefix" "J"}}))))

(deftest presigns-a-get
  (is (= (str "X-Amz-Algorithm=AWS4-HMAC-SHA256"
              "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
              "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host"
              "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404")
         (sigv4/presigned-query credentials "us-east-1"
                                {:method "GET" :host "examplebucket.s3.amazonaws.com" :path "/test.txt"
                                 :query {} :headers {} :expires-seconds 86400}
                                now))))

(deftest a-key-is-encoded-per-segment
  (is (= "a%20b/c%2Bd/%C4%97~.txt" (sigv4/encode-key "a b/c+d/ė~.txt"))))
