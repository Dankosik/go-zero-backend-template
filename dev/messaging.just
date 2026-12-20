# Exercise all required cases on disposable infrastructure.
messaging: tools
    bash dev/tools.sh messaging
    @scratch=$(mktemp -d); trap 'rm -r -- "$scratch"' EXIT; \
        REPO_SCRATCH="$scratch" python3 -IB dev/verify.py test template messaging
