[arg("OWNER", pattern="[a-z][a-z0-9]{0,30}")]
migrate OWNER:
    @go run ./dev/migrate "$1"
