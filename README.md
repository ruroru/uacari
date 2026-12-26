# uacari

Named after the red-faced monkey of the western Amazon.

A small client for S3 and what speaks its API (B2, R2, MinIO, Ceph). Bodies are
streamed both ways. No dependencies but Clojure; needs Java 17.

```clojure
(require '[jj.uacari :as s3])

(def movies
  (s3/bucket {:endpoint          "https://s3.eu-central-003.backblazeb2.com"
              :region            "eu-central-003"
              :bucket            "movies"
              :access-key-id     (System/getenv "S3_KEY_ID")
              :secret-access-key (System/getenv "S3_SECRET")}))

(s3/put-object! movies "a/info.edn" "{}" {:headers {:content-type "application/edn"}})
(s3/put-object! movies "a/film.mp4" (java.io.File. "film.mp4"))

(when-let [object (s3/get-object movies "a/info.edn")]
  (with-open [body (:body object)]
    (slurp body)))

(s3/download! movies "a/film.mp4" (java.io.File. "copy.mp4"))
(s3/head-object movies "a/film.mp4")                    ;=> size, etag, ... or nil
(run! println (map :key (s3/list-objects movies {:prefix "a/"})))
(into [] (s3/list-prefixes movies ""))                  ;=> ["a/"]
(s3/presigned-url movies "a/film.mp4" {:expires-seconds 3600})
(s3/delete-object! movies "a/film.mp4")
```

## Install

Pre-release (`0.1.0-SNAPSHOT`), not on Clojars. `lein install`, then:

```clojure
[org.clojars.jj/uacari "0.1.0-SNAPSHOT"]
```

## Behaviour

- **Missing object:** `nil`. A missing bucket throws (from `head-object` it is
  `nil` too, as S3 does not say which is missing).
- **Header and query names** may be keywords or strings, spelled as S3 spells
  them: `:versionId`, not `:version-id`.
- **Errors:** `ex-info` with `:type` `:jj.uacari/error` (plus `:status`,
  `:code`, `:message`) or `:jj.uacari/io-error`.
- **Retries:** 3 attempts on connection failures and 429, 500, 502, 503, 504.
  Set `:max-attempts` when requests are billed. An `InputStream` body is never
  retried and needs `:content-length`.
- **`download!`** writes a temporary file and renames it, so the target is
  whole or absent.
- **Listings** fetch pages as they are consumed, and again on each traversal.

See the docstring of `s3/bucket` for all options.

## Other operations

`request` signs and sends any other operation on a bucket or an object. The
body to send and the answer are S3's own XML.

```clojure
(with-open [body (:body (s3/request movies {:method :get :query {:versions "" :prefix "a/"}}))]
  (slurp body))

(s3/request movies {:method  :put :key "b/film.mp4"
                    :headers {:x-amz-copy-source "/movies/a/film.mp4"}})
```

## Limits

- `put-object!` sends one PUT, so 5 GB per object; larger ones need multipart
  through `request`.
- On a versioned bucket, which every B2 bucket is, a delete only hides the
  object: old versions stay, and are billed. Pass
  `{:query {:versionId "..."}}` to delete one for good.
- Not reachable: listing all buckets, S3 Express sessions, SigV4A
  (multi-region access points), and event streams (`SelectObjectContent`).
- `:timeout-ms` covers the wait for a response, not a download that stalls
  half way.

## Tests

`lein test` needs nothing. `lein test-server` runs against the S3 server in
`../s3`.

## License

EPL-2.0
