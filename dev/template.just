new-project MODULE DEST:
    go run ./dev/generator new-project "$@"

verify-product:
    bash dev/ci.sh product
