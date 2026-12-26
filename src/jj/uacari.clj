(ns jj.uacari
  "A client for S3 and what speaks its API: B2, R2, MinIO, Ceph.

   Bodies are streamed both ways, so an object's size never decides how much
   memory a call needs. Everything takes a bucket, made once with `bucket`.

   A missing object is nil. Every other refusal throws ex-info whose data has
   :type :jj.uacari/error with :status, :code and :message; a connection that
   failed on every attempt has :type :jj.uacari/io-error.

   The names in :headers and :query may be keywords or strings."
  (:require [clojure.string :as str]
            [jj.uacari.sigv4 :as sigv4]
            [jj.uacari.xml :as xml])
  (:import (java.io File IOException InputStream)
           (java.net URI)
           (java.net.http HttpClient HttpClient$Redirect HttpClient$Version HttpHeaders HttpRequest
                          HttpRequest$BodyPublisher HttpRequest$BodyPublishers HttpResponse
                          HttpResponse$BodyHandlers HttpTimeoutException)
           (java.nio.channels Channels FileChannel)
           (java.nio.charset StandardCharsets)
           (java.nio.file CopyOption Files OpenOption Path StandardCopyOption StandardOpenOption)
           (java.security DigestInputStream MessageDigest)
           (java.time Duration Instant ZonedDateTime)
           (java.time.format DateTimeFormatter)
           (java.util Optional UUID)
           (java.util.concurrent CompletableFuture ExecutionException ThreadLocalRandom TimeUnit TimeoutException)
           (java.util.function Supplier)
           (jj.uacari.sigv4 Credentials)))

(defrecord Bucket [scheme host base-path region credentials http-client timeout-ms max-attempts])

(defrecord ObjectInfo [size content-type etag last-modified metadata headers])
(defrecord ObjectContent [body size content-type etag last-modified metadata headers])

(defrecord Payload [publisher length hash repeatable?])

(def ^:private default-http-client
  (delay (-> (HttpClient/newBuilder)
             (.version HttpClient$Version/HTTP_1_1)
             (.followRedirects HttpClient$Redirect/NEVER)
             (.connectTimeout (Duration/ofSeconds 10))
             (.build))))

(defn- required ^String [options option]
  (let [value (get options option)]
    (when (or (not (string? value)) (str/blank? value))
      (throw (IllegalArgumentException. (str option " must be a non-blank string"))))
    value))

(defn bucket
  "A bucket to make requests against.

   Required: :endpoint (\"https://s3.eu-central-003.backblazeb2.com\"), :region,
   :bucket, :access-key-id, :secret-access-key.

   Optional:
     :session-token  for temporary credentials
     :addressing     :path (default, https://host/bucket/key) or
                     :virtual (https://bucket.host/key)
     :timeout-ms     how long to wait for a response to begin (default 60000);
                     an upload gets its size at 64 KiB/s on top
     :max-attempts   tries per request, for connection failures and 429, 500,
                     502, 503 and 504 (default 3)
     :http-client    your own java.net.http.HttpClient"
  ^Bucket [{:keys [session-token addressing timeout-ms max-attempts http-client]
            :or   {addressing :path timeout-ms 60000 max-attempts 3}
            :as   options}]
  (let [bucket-name (required options :bucket)
        endpoint    (URI/create (str/replace (required options :endpoint) #"/+$" ""))
        scheme      (.getScheme endpoint)
        port        (.getPort endpoint)
        authority   (if (or (neg? port) (= port (get {"https" 443 "http" 80} scheme)))
                      (.getHost endpoint)
                      (str (.getHost endpoint) ":" port))]
    (when-not (and (#{"http" "https"} scheme) (.getHost endpoint))
      (throw (IllegalArgumentException. (str ":endpoint must be an http or https URL: " endpoint))))
    (when-not (#{:path :virtual} addressing)
      (throw (IllegalArgumentException. ":addressing must be :path or :virtual")))
    (->Bucket scheme
              (if (= :virtual addressing) (str bucket-name "." authority) authority)
              (str (.getRawPath endpoint)
                   (when (= :path addressing) (str "/" (sigv4/uri-encode bucket-name))))
              (required options :region)
              (Credentials. (required options :access-key-id) (required options :secret-access-key) session-token)
              (or http-client @default-http-client)
              timeout-ms
              max-attempts)))

(defn- bytes-payload [^bytes data]
  (->Payload (HttpRequest$BodyPublishers/ofByteArray data) (alength data) (sigv4/sha256-hex data) true))

(def ^:private no-payload
  (->Payload (HttpRequest$BodyPublishers/noBody) 0 (sigv4/sha256-hex (byte-array 0)) true))

(defn- file-hash ^String [^Path file]
  (let [digest (MessageDigest/getInstance "SHA-256")]
    (with-open [stream (DigestInputStream. (Files/newInputStream file (make-array OpenOption 0)) digest)]
      (.transferTo stream (java.io.OutputStream/nullOutputStream)))
    (sigv4/hex (.digest digest))))

(defn- file-payload [^Path file]
  (->Payload (HttpRequest$BodyPublishers/ofFile file) (Files/size file) (file-hash file) true))

(defn- stream-payload [^InputStream stream content-length]
  (when-not (nat-int? content-length)
    (throw (IllegalArgumentException. "an InputStream body needs :content-length")))
  (->Payload (if (zero? (long content-length))
               (HttpRequest$BodyPublishers/noBody)
               (HttpRequest$BodyPublishers/fromPublisher
                 (HttpRequest$BodyPublishers/ofInputStream (reify Supplier (get [_] stream)))
                 (long content-length)))
             content-length sigv4/unsigned-payload false))

(defn- payload-of [body content-length]
  (cond
    (string? body)               (bytes-payload (.getBytes ^String body StandardCharsets/UTF_8))
    (bytes? body)                (bytes-payload body)
    (instance? Path body)        (file-payload body)
    (instance? File body)        (file-payload (.toPath ^File body))
    (instance? InputStream body) (stream-payload body content-length)
    :else (throw (IllegalArgumentException.
                   (str "body must be a String, byte[], File, Path or InputStream, not " (class body))))))

(defn- object-path
  "A blank key would address the bucket itself: deleting \"\" is DeleteBucket."
  ^String [bucket object-key]
  (when (or (not (string? object-key)) (= "" object-key))
    (throw (IllegalArgumentException. "an object key must be a non-empty string")))
  (str (:base-path bucket) "/" (sigv4/encode-key object-key)))

(defn- request-uri ^URI [bucket path ^String query-string]
  (URI/create (str (:scheme bucket) "://" (:host bucket) path
                   (when (seq query-string) (str "?" query-string)))))

(defn- http-request ^HttpRequest [bucket {:keys [method path query headers payload]}]
  (let [signed  (sigv4/signed-headers (:credentials bucket) (:region bucket)
                                      {:method       method
                                       :host         (:host bucket)
                                       :path         path
                                       :query        query
                                       :headers      headers
                                       :payload-hash (:hash payload)}
                                      (Instant/now))
        builder (.method (HttpRequest/newBuilder (request-uri bucket path (sigv4/canonical-query query)))
                         ^String method
                         ^HttpRequest$BodyPublisher (:publisher payload))]
    ;; HttpClient writes Host itself and refuses to be given one
    (doseq [[header value] (dissoc signed "host")]
      (.header builder (name header) (str value)))
    (.build builder)))

(defn- send-once
  "Waits for the response to begin. Not HttpRequest's own timeout: from JDK 26
   that also runs while the body is read, which would cut off a long download."
  ^HttpResponse [bucket request]
  (let [upload-ms (quot (* 1000 (long (:length (:payload request)))) 65536)
        ^CompletableFuture pending (.sendAsync ^HttpClient (:http-client bucket)
                                               (http-request bucket request)
                                               (HttpResponse$BodyHandlers/ofInputStream))]
    (try
      (.get pending (+ (long (:timeout-ms bucket)) upload-ms) TimeUnit/MILLISECONDS)
      (catch TimeoutException _
        (.cancel pending true)
        (throw (HttpTimeoutException. "no response in time")))
      (catch InterruptedException interrupted
        (.cancel pending true)
        (throw interrupted))
      (catch ExecutionException failure
        (throw (.getCause failure))))))

(defn- sleep-before-retry [^long attempt]
  (let [ceiling (* 200 (bit-shift-left 1 (min attempt 6)))]
    (Thread/sleep (.nextLong (ThreadLocalRandom/current) (quot ceiling 2) ceiling))))

(defn- reject-ambiguous-length
  "HTTP forbids sending both headers, but servers do, and HttpClient then
   believes Content-Length and returns the chunk framing as part of the body."
  [^HttpResponse response]
  (let [headers (.map (.headers response))]
    (when (and (get headers "transfer-encoding") (get headers "content-length"))
      (.close ^InputStream (.body response))
      (throw (ex-info "the server sent both Transfer-Encoding and Content-Length; the body cannot be trusted"
                      {:type ::error :status (.statusCode response) :code nil :message nil})))))

(def ^:private retryable-statuses #{429 500 502 503 504})

(defn- execute
  "Sends `request` and returns what `handle` makes of the response. `handle` is
   part of the attempt: an IOException while it reads the body is retried too."
  [bucket request handle]
  (let [attempts (if (:repeatable? (:payload request)) (long (:max-attempts bucket)) 1)]
    (loop [attempt 1]
      (let [last-attempt? (>= attempt attempts)
            outcome (try
                      (let [response (send-once bucket request)]
                        (reject-ambiguous-length response)
                        (if (and (not last-attempt?) (retryable-statuses (.statusCode response)))
                          (do (.close ^InputStream (.body response))
                              ::retry)
                          (handle response)))
                      (catch IOException failure
                        (if last-attempt?
                          (throw (ex-info (str "S3 request failed: " (:method request) " " (:path request) ": "
                                               (or (ex-message failure) (class failure)))
                                          {:type ::io-error} failure))
                          ::retry)))]
        (if (identical? ::retry outcome)
          (do (sleep-before-retry attempt)
              (recur (inc attempt)))
          outcome)))))

(defn- read-body ^bytes [^HttpResponse response]
  (with-open [^InputStream body (.body response)]
    (.readAllBytes body)))

(defn- success? [^HttpResponse response]
  (<= 200 (.statusCode response) 299))

(defn- error-of
  [^HttpResponse response]
  (let [status (.statusCode response)
        {:keys [code message]} (xml/parse-error
                                 (with-open [^InputStream body (.body response)]
                                   (.readNBytes body 65536)))]
    (ex-info (str "S3 answered " status (when code (str " " code)) (when message (str ": " message)))
             {:type ::error :status status :code code :message message})))

(defn- throw-unless-success [response]
  (when-not (success? response)
    (throw (error-of response))))

(defn- request-of [method path options]
  {:method  (str/upper-case (name method))
   :path    path
   :query   (:query options {})
   :headers (:headers options {})
   :payload no-payload})

(defn- header-value ^String [^HttpHeaders headers ^String header]
  (let [^Optional value (.firstValue headers header)]
    (.orElse value nil)))

(def ^:private ^:const metadata-prefix "x-amz-meta-")

(defn- object-info ^ObjectInfo [^HttpResponse response]
  (let [headers    (.headers response)
        header-map (into {} (map (fn [[header values]] [(str/lower-case header) (str/join ", " values)]))
                         (.map headers))]
    (->ObjectInfo (some-> (header-value headers "content-length") parse-long)
                  (header-value headers "content-type")
                  (xml/unquote-etag (header-value headers "etag"))
                  (some-> (header-value headers "last-modified")
                          (ZonedDateTime/parse DateTimeFormatter/RFC_1123_DATE_TIME)
                          (.toInstant))
                  (into {} (keep (fn [[^String header value]]
                                   (when (.startsWith header metadata-prefix)
                                     [(subs header (count metadata-prefix)) value])))
                        header-map)
                  header-map)))

(defn- or-missing
  "`handle`'s result for a found object, nil for one that does not exist. Only
   NoSuchKey means that: a 404 for the bucket, or from a proxy, throws."
  [handle]
  (fn [^HttpResponse response]
    (if (success? response)
      (handle response)
      (let [error (error-of response)]
        (when-not (= "NoSuchKey" (:code (ex-data error)))
          (throw error))))))

(defn get-object
  "The object as an `ObjectContent` whose :body is an open InputStream — close
   it — or nil when there is none. `options` may have :headers, such as
   {:range \"bytes=0-99\"}, and :query, such as {:versionId \"...\"}. A
   conditional header that does not hold throws, with :status 304 or 412."
  (^ObjectContent [bucket object-key] (get-object bucket object-key {}))
  (^ObjectContent [bucket object-key options]
   (execute bucket
            (request-of :get (object-path bucket object-key) options)
            (or-missing (fn [^HttpResponse response]
                          (map->ObjectContent (assoc (object-info response) :body (.body response))))))))

(defn- write-file!
  "Forced to disk before the caller renames it, so a crash cannot leave a
   full-size file of zeros under the final name."
  [^InputStream body ^Path file]
  (with-open [channel (FileChannel/open file (into-array OpenOption [StandardOpenOption/CREATE_NEW
                                                                     StandardOpenOption/WRITE]))]
    (.transferTo body (Channels/newOutputStream channel))
    (.force channel true)))

(defn download!
  "Downloads the object to the Path or File `target` and returns its
   `ObjectInfo`, or nil, touching nothing, when there is no object. `target`
   appears whole or not at all, replacing what was there."
  ^ObjectInfo [bucket object-key target]
  (let [^Path target (.toAbsolutePath (if (instance? File target) (.toPath ^File target) ^Path target))
        partial-file (.resolveSibling target (str "." (.getFileName target) ".part-" (UUID/randomUUID)))]
    (execute bucket
             (request-of :get (object-path bucket object-key) {})
             (or-missing
               (fn [^HttpResponse response]
                 (try
                   (with-open [^InputStream body (.body response)]
                     (write-file! body partial-file))
                   (Files/move partial-file target
                               (into-array CopyOption [StandardCopyOption/ATOMIC_MOVE
                                                       StandardCopyOption/REPLACE_EXISTING]))
                   (object-info response)
                   (finally
                     (Files/deleteIfExists partial-file))))))))

(defn head-object
  "The object's `ObjectInfo` without its body, or nil when S3 answers 404 (a
   HEAD response cannot say whether the key or the bucket is missing). Takes
   the `options` of `get-object`."
  (^ObjectInfo [bucket object-key] (head-object bucket object-key {}))
  (^ObjectInfo [bucket object-key options]
   (execute bucket
            (request-of :head (object-path bucket object-key) options)
            (fn [^HttpResponse response]
              (when-not (= 404 (.statusCode response))
                (throw-unless-success response)
                (object-info response))))))

(defn put-object!
  "Stores `body` — a String (as UTF-8), byte[], File, Path or InputStream —
   and returns its etag. At most 5 GB, S3's limit for one PUT.

   `options`:
     :headers         such as {:content-type \"image/png\" :x-amz-meta-owner \"jj\"}
     :content-length  required for an InputStream, which is read once and so
                      never retried"
  (^String [bucket object-key body] (put-object! bucket object-key body {}))
  (^String [bucket object-key body options]
   (let [path (object-path bucket object-key)]
     (execute bucket
              (assoc (request-of :put path options)
                :payload (payload-of body (:content-length options)))
              (fn [^HttpResponse response]
                (throw-unless-success response)
                (read-body response)
                (xml/unquote-etag (header-value (.headers response) "etag")))))))

(defn delete-object!
  "Deletes the object. Deleting one that does not exist succeeds, as in S3.
   Where versions are kept, as B2 always does, this only hides the object;
   :query {:versionId \"...\"} in `options` deletes one version for good."
  ([bucket object-key] (delete-object! bucket object-key {}))
  ([bucket object-key options]
   (execute bucket
            (request-of :delete (object-path bucket object-key) options)
            (fn [response]
              (throw-unless-success response)
              (read-body response)
              nil))))

(defn- bucket-path [bucket]
  (if (= "" (:base-path bucket)) "/" (:base-path bucket)))

(defn list-page
  "One page of the bucket: a `ListPage` of :objects, :prefixes and
   :next-token (nil on the last page).

   `options`: :prefix, :delimiter, :start-after, :max-keys, :token."
  ([bucket] (list-page bucket {}))
  ([bucket {:keys [prefix delimiter start-after max-keys token]}]
   (execute bucket
            (request-of :get (bucket-path bucket)
                        {:query (cond-> {:list-type "2" :encoding-type "url"}
                                  prefix (assoc :prefix prefix)
                                  delimiter (assoc :delimiter delimiter)
                                  start-after (assoc :start-after start-after)
                                  max-keys (assoc :max-keys max-keys)
                                  token (assoc :continuation-token token))})
            (fn [response]
              (throw-unless-success response)
              (xml/parse-list-page (read-body response))))))

(defn- all-pages [bucket options]
  (iteration (fn [token] (list-page bucket (cond-> options token (assoc :token token))))
             :kf :next-token
             :initk (:token options)))

(defn list-objects
  "Every `ObjectSummary` across all pages, for the options `list-page` takes.
   Pages are fetched as they are consumed, and again each time it is reduced."
  ([bucket] (list-objects bucket {}))
  ([bucket options] (eduction (mapcat :objects) (all-pages bucket options))))

(defn list-prefixes
  "Every \"folder\" directly under `prefix`, `/` being the separator."
  [bucket ^String prefix]
  (eduction (mapcat :prefixes) (all-pages bucket {:prefix prefix :delimiter "/"})))

(defn request
  "Signs and sends any other S3 operation on the bucket or, with :key, on an
   object, and returns an `ObjectContent` whose :body is the open answer, close
   it. Unlike `get-object` this throws for a missing object.

     (request bucket {:method :post :key \"a.mp4\" :query {:uploads \"\"}})

   Also takes :headers, and :body and :content-length as `put-object!` does.
   S3 can answer CopyObject and CompleteMultipartUpload with status 200 and an
   <Error> body, so read what those return."
  ^ObjectContent [bucket {:keys [method body content-length] object-key :key :as options}]
  (when-not (#{:get :head :put :post :delete} method)
    (throw (IllegalArgumentException. ":method must be :get, :head, :put, :post or :delete")))
  (execute bucket
           (cond-> (request-of method
                               (if (contains? options :key) (object-path bucket object-key) (bucket-path bucket))
                               options)
             body (assoc :payload (payload-of body content-length)))
           (fn [^HttpResponse response]
             (throw-unless-success response)
             (map->ObjectContent (assoc (object-info response) :body (.body response))))))

(defn presigned-url
  "A URL that lets whoever holds it make one kind of request without
   credentials. Sends nothing.

   `options`:
     :method           :get (default), :put, :head or :delete
     :expires-seconds  1 to 604800 (default 900)
     :query            such as {:response-content-disposition \"attachment\"}
     :headers          headers the holder must send exactly as given"
  (^String [bucket object-key] (presigned-url bucket object-key {}))
  (^String [bucket object-key {:keys [method expires-seconds query headers]
                               :or   {method :get expires-seconds 900 query {} headers {}}}]
   (when-not (#{:get :put :head :delete} method)
     (throw (IllegalArgumentException. ":method must be :get, :put, :head or :delete")))
   (when-not (and (int? expires-seconds) (<= 1 (long expires-seconds) 604800))
     (throw (IllegalArgumentException. ":expires-seconds must be 1 to 604800")))
   (let [path (object-path bucket object-key)]
     (str (request-uri bucket path
                       (sigv4/presigned-query (:credentials bucket) (:region bucket)
                                              {:method          (str/upper-case (name method))
                                               :host            (:host bucket)
                                               :path            path
                                               :query           query
                                               :headers         headers
                                               :expires-seconds expires-seconds}
                                              (Instant/now)))))))
