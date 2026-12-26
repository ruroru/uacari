(ns jj.uacari.xml
  "The two XML documents S3 answers with: a listing page and an error."
  (:import (java.io ByteArrayInputStream)
           (java.net URLDecoder)
           (java.nio.charset StandardCharsets)
           (java.time Instant)
           (javax.xml.parsers DocumentBuilderFactory)
           (org.w3c.dom Element Node NodeList)
           (org.xml.sax ErrorHandler)))

(defrecord ObjectSummary [key size last-modified etag])
(defrecord ListPage [objects prefixes next-token])
(defrecord ErrorDocument [code message])

(defn- parse-root ^Element [^bytes document]
  (let [factory (doto (DocumentBuilderFactory/newInstance)
                  (.setFeature "http://apache.org/xml/features/disallow-doctype-decl" true))
        builder (doto (.newDocumentBuilder factory)
                  ;; the default handler prints to stderr; parse still throws
                  (.setErrorHandler (reify ErrorHandler
                                      (warning [_ _])
                                      (error [_ _])
                                      (fatalError [_ problem] (throw problem)))))]
    (.getDocumentElement (.parse builder (ByteArrayInputStream. document)))))

(defn- children [^Element parent ^String tag]
  (let [^NodeList nodes (.getChildNodes parent)]
    (into []
          (comp (map (fn [index] (.item nodes (int index))))
                (filter (fn [^Node node] (= tag (.getNodeName node)))))
          (range (.getLength nodes)))))

(defn- child-text ^String [^Element parent ^String tag]
  (some-> ^Node (first (children parent tag)) (.getTextContent)))

(defn unquote-etag ^String [^String etag]
  (some-> etag (.replace "\"" "")))

(defn parse-list-page ^ListPage [^bytes document]
  (let [root        (parse-root document)
        ;; Requested so that keys XML cannot carry survive; a server may ignore it.
        decode-name (if (= "url" (child-text root "EncodingType"))
                      (fn [^String text] (URLDecoder/decode text StandardCharsets/UTF_8))
                      identity)
        truncated?  (= "true" (child-text root "IsTruncated"))
        next-token  (child-text root "NextContinuationToken")]
    (when (and truncated? (not (seq next-token)))
      (throw (ex-info "S3 listing is truncated but has no continuation token"
                      {:type :jj.uacari/error})))
    (->ListPage
      (mapv (fn [content]
              (->ObjectSummary (decode-name (child-text content "Key"))
                               (some-> (child-text content "Size") parse-long)
                               (some-> (child-text content "LastModified") Instant/parse)
                               (unquote-etag (child-text content "ETag"))))
            (children root "Contents"))
      (mapv (fn [prefix] (decode-name (child-text prefix "Prefix")))
            (children root "CommonPrefixes"))
      (when truncated? next-token))))

(defn parse-error
  "The error S3 described, or just the text when it is not S3's XML (a proxy's
   HTML page, say)."
  ^ErrorDocument [^bytes document]
  (let [as-text (fn [] (->ErrorDocument nil (String. document StandardCharsets/UTF_8)))]
    (if (zero? (alength document))
      (->ErrorDocument nil nil)
      (try
        (let [root (parse-root document)]
          (if (= "Error" (.getNodeName root))
            (->ErrorDocument (child-text root "Code") (child-text root "Message"))
            (as-text)))
        (catch org.xml.sax.SAXException _ (as-text))))))
