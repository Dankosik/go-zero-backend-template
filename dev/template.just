[group("template")]
new-project MODULE DEST *options:
    go run ./dev/generator new-project "$@"

[group("template")]
verify-product:
    bash dev/ci.sh product
