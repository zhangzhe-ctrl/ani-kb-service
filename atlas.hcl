env "app" {
  url = getenv("ATLAS_DATABASE_URL")
  dev = getenv("ATLAS_DEV_URL")
  migration {
    dir              = "file://migrations"
    revisions_schema = "atlas_kb"
    exec_order       = LINEAR
    lock_timeout     = "120s"
  }
}
