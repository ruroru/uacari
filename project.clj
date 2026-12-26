(defproject org.clojars.jj/uacari "0.1.0-SNAPSHOT"
  :description "S3-compatible object storage client with streaming bodies and no dependencies"
  :url "https://github.com/ruroru/uacari"
  :license {:name "EPL-2.0"
            :url  "https://www.eclipse.org/legal/epl-2.0/"}

  :dependencies [[org.clojure/clojure "1.12.5"]]

  :deploy-repositories [["clojars" {:url      "https://repo.clojars.org"
                                    :username :env/clojars_user
                                    :password :env/clojars_pass
                                    :sign-releases false}]]

  :global-vars {*warn-on-reflection* true}

  :profiles
  ;; The S3 server in ../s3, from source: its coordinates are those of the
  ;; potoroo HTTP client on Clojars, so it cannot be a dependency.
  {:server {:source-paths ["../s3/src"]
            :test-paths   ^:replace ["integration"]
            :dependencies [[org.clojure/data.xml "0.2.0-alpha9"]
                           [org.clojure/tools.logging "1.3.0"]
                           [org.slf4j/slf4j-nop "2.0.16"]
                           [ring/ring-core "1.13.0"]
                           [ring/ring-jetty-adapter "1.13.0"]]}}

  :aliases {"test-server" ["with-profile" "+server" "test"]}

  :plugins [[org.clojars.jj/bump "1.0.4"]
            [org.clojars.jj/bump-md "1.1.0"]
            [org.clojars.jj/lein-git-tag "1.0.1"]
            [org.clojars.jj/strict-check "1.1.0"]])
