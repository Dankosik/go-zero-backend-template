new-project MODULE DEST *options:
    go run ./dev/generator new-project "$@"

verify-product:
    bash dev/ci.sh product
