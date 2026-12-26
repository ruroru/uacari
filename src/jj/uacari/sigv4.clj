(ns jj.uacari.sigv4
  "AWS Signature Version 4 for S3: signed headers and presigned URLs."
  (:require [clojure.string :as str])
  (:import (java.nio.charset StandardCharsets)
           (java.security MessageDigest)
           (java.time Instant ZoneOffset)
           (java.time.format DateTimeFormatter)
           (java.util HexFormat)
           (javax.crypto Mac)
           (javax.crypto.spec SecretKeySpec)))

;; A deftype, not a record: printing one must not print the secret.
(deftype Credentials [^String access-key-id ^String secret-access-key ^String session-token])

(def ^:const unsigned-payload "UNSIGNED-PAYLOAD")

(def ^:private ^DateTimeFormatter amz-date-format
  (.withZone (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'") ZoneOffset/UTC))

(def ^:private ^HexFormat lower-hex (HexFormat/of))
(def ^:private ^HexFormat upper-hex (.withUpperCase (HexFormat/of)))

(defn hex ^String [^bytes data]
  (.formatHex lower-hex data))

(defn- utf8 ^bytes [^String text]
  (.getBytes text StandardCharsets/UTF_8))

(defn sha256-hex ^String [^bytes data]
  (hex (.digest (MessageDigest/getInstance "SHA-256") data)))

(defn- hmac ^bytes [^bytes signing-key ^String text]
  (let [mac (Mac/getInstance "HmacSHA256")]
    (.init mac (SecretKeySpec. signing-key "HmacSHA256"))
    (.doFinal mac (utf8 text))))

(defn- unreserved? [^long code]
  (or (<= (int \A) code (int \Z))
      (<= (int \a) code (int \z))
      (<= (int \0) code (int \9))
      (= code (int \-)) (= code (int \_)) (= code (int \.)) (= code (int \~))))

(defn uri-encode
  "Percent-encodes every byte outside RFC 3986's unreserved set, `/` included."
  ^String [^String text]
  (let [encoded (StringBuilder.)]
    (doseq [signed-byte (utf8 text)]
      (let [code (bit-and (long signed-byte) 0xff)]
        (if (unreserved? code)
          (.append encoded (char code))
          (-> encoded (.append "%") (.append (.toHexDigits upper-hex (unchecked-byte code)))))))
    (.toString encoded)))

(defn encode-key
  "An object key as a URL path: each segment encoded, the slashes kept."
  ^String [^String object-key]
  (str/join "/" (map uri-encode (str/split object-key #"/" -1))))

(defn canonical-query ^String [query]
  (->> query
       (map (fn [[param value]] [(uri-encode (name param)) (uri-encode (str value))]))
       (sort)
       (map (fn [[param value]] (str param "=" value)))
       (str/join "&")))

(defn- canonical-headers [headers]
  (into (sorted-map)
        (map (fn [[header value]]
               [(str/lower-case (name header))
                (str/replace (str/trim (str value)) #" +" " ")]))
        headers))

(defn- credential-scope ^String [^String date region]
  (str (subs date 0 8) "/" region "/s3/aws4_request"))

(defn- signature
  ^String [^Credentials credentials region date {:keys [method path query headers payload-hash]}]
  (let [canonical-request (str/join "\n" [method
                                          path
                                          (canonical-query query)
                                          (str/join (map (fn [[header value]] (str header ":" value "\n")) headers))
                                          (str/join ";" (keys headers))
                                          payload-hash])
        string-to-sign    (str/join "\n" ["AWS4-HMAC-SHA256" date (credential-scope date region)
                                          (sha256-hex (utf8 canonical-request))])]
    (-> (utf8 (str "AWS4" (.-secret-access-key credentials)))
        (hmac (subs date 0 8))
        (hmac region)
        (hmac "s3")
        (hmac "aws4_request")
        (hmac string-to-sign)
        (hex))))

(defn signed-headers
  "The headers to send with `request`, Authorization included. `request` has
   :method, :host, :path (already encoded), :query, :headers and :payload-hash."
  [^Credentials credentials region request ^Instant now]
  (let [date    (.format amz-date-format now)
        token   (.-session-token credentials)
        to-send (cond-> (assoc (:headers request)
                          "host" (:host request)
                          "x-amz-content-sha256" (:payload-hash request)
                          "x-amz-date" date)
                  token (assoc "x-amz-security-token" token))
        headers (canonical-headers to-send)]
    ;; sent as given: only the signature is over the collapsed whitespace
    (assoc to-send
      "authorization"
      (str "AWS4-HMAC-SHA256 Credential=" (.-access-key-id credentials) "/" (credential-scope date region)
           ",SignedHeaders=" (str/join ";" (keys headers))
           ",Signature=" (signature credentials region date (assoc request :headers headers))))))

(defn presigned-query
  "The query string that authorizes `request` for :expires-seconds from `now`."
  ^String [^Credentials credentials region request ^Instant now]
  (let [date    (.format amz-date-format now)
        token   (.-session-token credentials)
        headers (canonical-headers (assoc (:headers request) "host" (:host request)))
        query   (cond-> (assoc (:query request)
                          "X-Amz-Algorithm" "AWS4-HMAC-SHA256"
                          "X-Amz-Credential" (str (.-access-key-id credentials) "/" (credential-scope date region))
                          "X-Amz-Date" date
                          "X-Amz-Expires" (:expires-seconds request)
                          "X-Amz-SignedHeaders" (str/join ";" (keys headers)))
                  token (assoc "X-Amz-Security-Token" token))]
    (str (canonical-query query)
         "&X-Amz-Signature="
         (signature credentials region date
                    (assoc request :headers headers :query query :payload-hash unsigned-payload)))))
