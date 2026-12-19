#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C GOENV=off GOWORK=off GOTOOLCHAIN=local GOFLAGS=
export BUILDX_GIT_INFO=false BUILDX_GIT_LABELS=false
cd "$(dirname "$0")/.."

die() {
    echo "images: $*" >&2
    exit 1
}

cleanup() {
    local status=$? ref
    trap - EXIT
    set +e
    if [[ -n $scan_pid ]]; then
        kill "$scan_pid" 2>/dev/null
        wait "$scan_pid" 2>/dev/null
    fi
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null || status=1; fi
    if [[ -n $builder ]]; then docker buildx rm "$builder" || status=1; fi
    if [[ -n $registry ]]; then docker rm -fv "$registry" >/dev/null || status=1; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null || status=1; fi
    while IFS= read -r ref; do
        docker image rm "$ref" >/dev/null || status=1
    done < "$tmp/pulls"
    while IFS= read -r ref; do
        if docker image inspect "$ref" >/dev/null 2>&1; then
            docker image rm "$ref" >/dev/null || status=1
        fi
    done < "$tmp/local"
    if [[ -n $lock ]]; then rmdir "$lock" || status=1; fi
    rm -rf "$tmp" || status=1
    exit "$status"
}

start_builder() {
    local registry_image buildkit_image plugins plugin path host engine
    registry_image=$(jq -er '.registry | select(test("^registry:3[.0-9]*@sha256:[0-9a-f]{64}$"))' build/images.lock.json)
    buildkit_image=$(jq -er '.buildkit | select(test("^moby/buildkit:v[0-9.]+@sha256:[0-9a-f]{64}$"))' build/images.lock.json)

    plugins=$(docker info --format '{{json .ClientInfo.Plugins}}')
    host=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
    [[ $host == unix://* ]] || die 'verification requires a local Docker socket'
    engine=$(docker version --format '{{.Server.Version}}')
    [[ ${engine%%.*} =~ ^[0-9]+$ && ${engine%%.*} -ge 28 ]] || die 'loopback publishing requires Docker Engine 28+'
    unset DOCKER_CONTEXT
    export DOCKER_HOST="$host"
    export DOCKER_CONFIG="$tmp/docker" BUILDX_CONFIG="$tmp/buildx"
    mkdir -p "$DOCKER_CONFIG/cli-plugins"
    for plugin in buildx compose; do
        path=$(jq -er --arg name "$plugin" '.[] | select(.Name==$name) | .Path' <<< "$plugins")
        ln -s "$path" "$DOCKER_CONFIG/cli-plugins/docker-$plugin"
    done
    builder="verify-$run"
    docker buildx create --name "$builder" --driver docker-container \
        --driver-opt "image=$buildkit_image" --buildkitd-flags=--oci-worker-net=bridge --bootstrap
    if [[ $mode == runtime ]]; then return; fi
    network=$(docker network create "verify-$run")
    registry=$(docker run --detach --rm --network "$network" --publish 127.0.0.1::5000 "$registry_image")
    endpoint=$(docker port "$registry" 5000/tcp)
    [[ $endpoint =~ ^127\.0\.0\.1:[0-9]+$ ]] || die 'expected a loopback registry'
    curl -fsS --noproxy '*' --retry 8 --retry-all-errors --retry-delay 1 --max-time 3 "http://$endpoint/v2/" >/dev/null
}

bake_images() {
    local id ctx ids dest seed=''
    local flags=(--provenance=false)
    local cache=()
    if [[ ( $mode == check || $mode == runtime ) && -n ${REPO_LAYER_IMPORT:-} &&
          -f $REPO_LAYER_IMPORT/$platform/revision ]]; then
        seed=$(cat "$REPO_LAYER_IMPORT/$platform/revision")
        if [[ ! $seed =~ ^[0-9a-f]{40}$ ]] || ! git merge-base --is-ancestor "$seed" "$revision" 2>/dev/null; then
            seed=''
        fi
    fi
    while IFS= read -r id; do
        ctx="$contexts/$id"
        mkdir -p "$out/images/$id"
        if [[ $mode == verify || $mode == check ]]; then
            (cd "$ctx" && find . -type f -print0 | sort -z | xargs -0 sha256sum) > "$out/images/$id/context.sha256"
        fi
        if [[ $mode == verify && -n ${REPO_LAYER_EXPORT:-} ]]; then
            dest="$REPO_LAYER_EXPORT/$platform/$id"
            mkdir -p "$dest"
            cache+=(--allow "fs.write=$dest" --set "${id//\//_}.cache-to=type=local,dest=$dest,mode=max")
        elif [[ -n $seed ]]; then
            dest="$REPO_LAYER_IMPORT/$platform/$id"
            if [[ -f $dest/index.json ]]; then
                if [[ ${#cache[@]} == 0 ]]; then
                    epoch=$(git log -1 --format=%ct "$seed")
                    echo "Reusing build timestamp from $seed for $revision"
                fi
                echo "Importing BuildKit layers for $id"
                cache+=(--allow "fs.read=$dest" --set "${id//\//_}.cache-from=type=local,src=$dest")
            fi
        fi
        cp .dockerignore build/Dockerfile "$ctx/"
    done < "$tmp/ids"
    ids=$(paste -sd, "$tmp/ids")
    export COMMANDS="$ids" CONTEXTS="$contexts" PLATFORM="$platform" REPOSITORY="$1"
    export SOURCE="$source" REVISION="$revision" SOURCE_DATE_EPOCH="$epoch" LAYOUT=''
    if [[ $mode == image ]]; then
        flags+=(--metadata-file "$tmp/build.json")
    else
        docker buildx build --builder "$builder" --check --platform "$platform" "$contexts/${ids%%,*}"
        flags+=(--builder "$builder")
    fi
    if [[ $mode == verify || $mode == check ]]; then
        LAYOUT="$out/images"
        jq -n --arg layout "$LAYOUT" '{
            default:[{type:"reject"}], transports:{oci:{($layout):[{type:"insecureAcceptAnything"}]}}
        }' > "$tmp/policy.json"
        flags=(--builder "$builder" --allow "fs.write=$LAYOUT" --metadata-file "$tmp/build.json" "--provenance=mode=min,version=v1")
    fi
    docker buildx bake -f build/docker-bake.hcl --allow "fs.read=$contexts" --sbom=false "${flags[@]}" ${cache[@]+"${cache[@]}"} images
    if [[ $mode == verify && -n ${REPO_LAYER_EXPORT:-} ]]; then
        printf '%s\n' "$revision" > "$REPO_LAYER_EXPORT/$platform/revision"
    fi
}

local_image() {
    local id=$1 dir="$out/images/$1" repo="local-$checkout/$1" image
    image=$(docker image inspect --format '{{.Id}}' "$repo:local")
    [[ $image =~ ^sha256:[a-f0-9]{64}$ ]] || die "missing local image ID for $id"
    if [[ $mode == image ]]; then
        jq -e --arg key "${id//\//_}" --arg image "$image" '
            .[$key] | .["containerimage.config.digest"] == $image or .["containerimage.digest"] == $image
        ' "$tmp/build.json" >/dev/null || die "local image ID for $id differs from this build"
    fi
    jq -n --arg id "$id" --arg repository "$repo" --arg image "$image" \
        --arg platform "$platform" --arg revision "$revision" \
        '{id:$id,repository:$repository,image_id:$image,platform:$platform,revision:$revision,local:true}' \
        > "$dir/image.json"
    set_ref "$id" "$image"
    if [[ $mode == runtime ]]; then printf '%s\n' "$dir/image.json"; fi
}

publish_local() {
    local snapshot=$1 target dir state=out/local
    if [[ -n $snapshot ]]; then
        mkdir "$snapshot"
        cp "$plan" "$out/refs.json" "$snapshot/"
    fi
    if [[ -e $state/refs.json ]]; then
        jq -se 'if length == 2 and all(.[]; type == "object") then add
            else error("invalid local image map") end' "$state/refs.json" "$out/refs.json" > "$state/refs.tmp"
    else
        cp "$out/refs.json" "$state/refs.tmp"
    fi
    while IFS= read -r target; do
        dir="$state/images/$target"
        mkdir -p "$dir"
        cp "$out/images/$target/image.json" "$dir/image.tmp"
        mv "$dir/image.tmp" "$dir/image.json"
        printf '%s\n' "$dir/image.json"
    done < "$tmp/ids"
    mv "$state/refs.tmp" "$state/refs.json"
}

set_ref() {
    jq --arg id "$1" --arg ref "$2" '.[$id]=$ref' "$out/refs.json" > "$out/refs.tmp"
    mv "$out/refs.tmp" "$out/refs.json"
}

blob_path() {
    [[ $2 =~ ^sha256:[a-f0-9]{64}$ ]] || die "invalid descriptor digest"
    printf '%s/oci/blobs/sha256/%s\n' "$1" "${2#*:}"
}

candidate_image() {
    local id=$1 dir="$out/images/$1" repo="$endpoint/$run/$1"
    local digest index manifest config attestation provenance
    digest=$(jq -er --arg tag "$repo:candidate" '.[] | select(.["image.name"] == $tag) | .["containerimage.digest"]' "$tmp/build.json")
    index=$(blob_path "$dir" "$digest")
    printf '%s  %s\n' "${digest#*:}" "$index" | sha256sum -c -
    skopeo --policy "$tmp/policy.json" copy --all --preserve-digests --dest-no-creds --dest-tls-verify=false \
        --digestfile "$tmp/copied" "oci:$dir/oci:candidate" "docker://$repo:candidate"
    [[ $(cat "$tmp/copied") == "$digest" ]] || die "registry changed the index for $id"

    manifest=$(jq -er 'select(.manifests|length==2) | .manifests[] |
        select(.platform.os=="linux" and .platform.architecture=="amd64") | .digest' "$index")
    config=$(jq -er '.config.digest' "$(blob_path "$dir" "$manifest")")
    attestation=$(jq -er --arg m "$manifest" '.manifests[] | select(
        .annotations["vnd.docker.reference.digest"]==$m and
        .annotations["vnd.docker.reference.type"]=="attestation-manifest") | .digest' "$index")
    provenance=$(jq -er --arg m "$manifest" 'select(.subject.digest==$m and (.layers|length)==1) |
        .layers[] | select(.mediaType=="application/vnd.in-toto+json") | .digest' "$(blob_path "$dir" "$attestation")")
    cp "$(blob_path "$dir" "$provenance")" "$dir/provenance.json"
    jq -e --arg m "${manifest#*:}" '.predicateType=="https://slsa.dev/provenance/v1" and
        (.subject|length)==1 and .subject[0].digest.sha256==$m' "$dir/provenance.json" >/dev/null
    jq -e --arg id "$id" --arg repository "$repo" --arg digest "$digest" --arg manifest "$manifest" \
        --arg config "$config" --arg platform "$platform" --arg revision "$revision" --argjson epoch "$epoch" '
        select(.architecture=="amd64" and .os=="linux") |
        {id:$id, repository:$repository, digest:$digest, manifest:$manifest, config:$config,
        platform:$platform, revision:$revision, source_date_epoch:$epoch, rootfs:.rootfs.diff_ids}
    ' "$(blob_path "$dir" "$config")" > "$dir/image.json"
    set_ref "$id" "$repo@$manifest"
}

elf_headers() {
    local go_image
    if command -v readelf >/dev/null; then
        readelf -hl "$1"
    else
        go_image=$(awk '$1=="FROM" && $2=="--platform=$BUILDPLATFORM" {print $3}' build/Dockerfile)
        if ! docker image inspect "$go_image" >/dev/null 2>&1; then
            docker pull "$go_image" >&2
        fi
        docker run --rm --pull=never --network=none --read-only --cap-drop=ALL \
            --security-opt=no-new-privileges --user 65532:65532 \
            --mount "type=bind,source=$1,target=/app,readonly" \
            --entrypoint readelf "$go_image" -hl /app
    fi
}

inspect_image() {
    local id=$1 dir="$out/images/$1" ref hash
    ref=$(jq -er --arg id "$id" '.[$id]' "$out/refs.json")
    if [[ $mode == runtime ]]; then
        [[ $(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$ref") == "$platform" ]] || die 'unexpected image platform'
        [[ $(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$ref") == "$revision" ]] ||
            die 'runtime image revision differs from checkout'
    else
        docker pull --platform "$platform" "$ref"
        printf '%s\n' "$ref" >> "$tmp/pulls"
    fi
    container=$(docker create --platform "$platform" --pull=never "$ref")
    docker cp "$container:/app" "$tmp/app"
    docker cp "$container:/etc/ssl/certs/ca-certificates.crt" "$tmp/ca.crt"
    docker rm -v "$container" >/dev/null
    container=
    [[ -s $tmp/app && ! -L $tmp/app ]] || die "missing executable in $id"
    [[ -s $tmp/ca.crt && ! -L $tmp/ca.crt ]] || die "missing CA bundle in $id"
    (cd "$tmp" && go version -m -json app) | jq -S . > "$dir/go-version.json"
    jq -e --arg module "$module" --arg pkg "$module/services/${id%/*}/cmd/${id#*/}" '
        .Main.Path == $module and .Path == $pkg and
        (.Settings | from_entries | .CGO_ENABLED == "0" and .GOOS == "linux" and .GOARCH == "amd64")
    ' "$dir/go-version.json" >/dev/null || die "unexpected executable in $id"
    elf_headers "$tmp/app" > "$tmp/elf"
    grep -Eq 'Machine: +Advanced Micro Devices X86-64' "$tmp/elf"
    if grep -Eq 'INTERP|DYNAMIC' "$tmp/elf"; then die "expected a static ELF in $id"; fi
    hash=$(sha256sum < "$tmp/app")
    jq --arg hash "${hash%% *}" '.binary_sha256=$hash' "$dir/image.json" > "$dir/image.tmp"
    mv "$dir/image.tmp" "$dir/image.json"
    if [[ $mode != runtime ]]; then
        REPO_IMAGE_APP="$tmp/app" python3 -IB dev/security.py image "$ref" "$dir"
    fi
    rm "$tmp/app" "$tmp/ca.crt"
}

check_group() {
    local out=$1 start target probe=verify
    local module revision epoch checkout
    module=$(go list -m -f '{{.Path}}')
    revision=$(git rev-parse HEAD)
    epoch=$(git log -1 --format=%ct)
    start=$SECONDS
    "$tmp/repo" contexts "$contexts" "$platform" "$2" "$out/plan.json" > "$tmp/ids"
    mkdir "$out/images"
    echo '{}' > "$out/refs.json"
    if [[ $mode == runtime ]]; then
        probe=runtime
        checkout="$run"
        while IFS= read -r target; do
            printf 'local-%s/%s:local\n' "$checkout" "$target" >> "$tmp/local"
        done < "$tmp/ids"
        bake_images "local-$checkout"
        while IFS= read -r target; do
            local_image "$target" </dev/null
        done < "$tmp/ids"
    else
        bake_images "$endpoint/$run"
        while IFS= read -r target; do candidate_image "$target" </dev/null; done < "$tmp/ids"
    fi
    echo "Image build took $((SECONDS-start))s"
    start=$SECONDS
    if [[ -n $scan_pid ]]; then
        if ! wait "$scan_pid"; then
            scan_pid=''
            die 'Grype database preparation failed'
        fi
        scan_pid=''
        echo "Grype wait took $((SECONDS-start))s"
        start=$SECONDS
    fi
    while IFS= read -r target; do inspect_image "$target" </dev/null; done < "$tmp/ids"
    if [[ $mode == runtime ]]; then
        echo "Image runtime checks took $((SECONDS-start))s"
    else
        echo "Image checks and scans took $((SECONDS-start))s"
    fi
    start=$SECONDS
    bash dev/smoke.sh "$probe" "$out"
    echo "Image smoke took $((SECONDS-start))s"
}

[[ $# -ge 1 && $# -le 3 ]] || die 'expected image [S[/C]], verify DIR or check|runtime DIR [WORKER]'
mode=$1
tmp=$(mktemp -d "${TMPDIR:-/tmp}/images.XXXXXXXX")
contexts="$tmp/context"
touch "$tmp/pulls" "$tmp/local"
container='' builder='' registry='' network='' lock='' scan_pid=''
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
run=$(basename "$tmp" | tr '[:upper:]' '[:lower:]')
go build -mod=readonly -o "$tmp/repo" ./dev/repo
module=$(go list -m -f '{{.Path}}')
awk '$1=="FROM" { print ($2=="--platform=$BUILDPLATFORM" ? $3 : $2) }' build/Dockerfile |
    jq -Rse 'split("\n") | map(select(length>0)) | length == 2 and
        all(.[];test(":[^@]+@sha256:[a-f0-9]{64}$"))' >/dev/null || die 'expected two pinned base images'
source="https://$module"
if [[ ${GITHUB_REPOSITORY:-} =~ ^[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$ ]]; then
    source="https://github.com/$GITHUB_REPOSITORY"
fi

case "$mode" in
    image)
        [[ $# -le 2 || $3 == /* ]] || die 'expected an absolute snapshot path for one group'
        out="$tmp"
        plan="$contexts/plan.json"
        platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
        "$tmp/repo" contexts "$contexts" "$platform" "${@:2:1}" > "$tmp/ids"
        checkout=$(pwd -P | shasum -a 256 | cut -c 1-16)
        revision=local
        epoch=0
        if [[ $(git rev-parse --show-toplevel 2>/dev/null || :) == "$(pwd -P)" ]] && git rev-parse --verify HEAD >/dev/null 2>&1; then
            revision="$(git rev-parse HEAD)-local"
            epoch=$(git log -1 --format=%ct)
        fi
        mkdir -p out/local
        deadline=$((SECONDS+1800))
        if ! mkdir out/local/.image-lock 2>/dev/null; then
            echo 'Waiting for out/local/.image-lock (see build/README.md for recovery)' >&2
            until mkdir out/local/.image-lock 2>/dev/null; do
                (( SECONDS < deadline )) || die 'timed out waiting for out/local/.image-lock'
                sleep 0.2
            done
        fi
        lock=out/local/.image-lock
        echo '{}' > "$out/refs.json"
        bake_images "local-$checkout"
        while IFS= read -r target; do local_image "$target" </dev/null; done < "$tmp/ids"
        publish_local "${3:-}"
        ;;
    verify|check|runtime)
        [[ $mode != verify || $# == 2 ]] || die 'unexpected verification arguments'
        [[ ${2:-} == /* && -d $2 ]] || die 'expected a new absolute run directory'
        out=$(cd "$2" && pwd -P)
        platform=linux/amd64
        if [[ $(uname -sm) != 'Linux x86_64' || $(docker version --format '{{.Server.Os}}/{{.Server.Arch}}') != "$platform" ]]; then
            echo 'images: cross-platform run for local evidence only, native Linux amd64 CI required' >&2
        fi
        if [[ $mode == check ]]; then
            python3 -IB dev/security.py database "$REPO_SCRATCH" &
            scan_pid=$!
        fi
        start_builder
        if [[ $mode == verify ]]; then
            check_group "$out" --plan
        else
            check_group "$out" --focus
        fi
        if [[ -n ${3:-} ]]; then
            cd "$3"
            contexts="$tmp/worker-context"
            check_group "$REPO_SCRATCH/worker" --plan
        fi
        ;;
    *) die 'expected image [S[/C]] or verify DIR' ;;
esac
