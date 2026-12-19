[arg("OWNER", pattern="[a-z][a-z0-9]{0,30}")]
migrate OWNER:
    @go run ./dev/migrate "$1"

check-migrations BASE="":
    @python3 -IB dev/migrations.py check "$1"

migration-bundle TARGET DIGEST DEST:
    @python3 -IB dev/migrations.py package "$@"
