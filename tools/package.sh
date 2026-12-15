#!/bin/sh
set -eu
export TZ=UTC LC_ALL=C

die() { printf '%s\n' "$*" >&2; exit 1; }
[ "$#" -eq 4 ] || [ "$#" -eq 5 ] ||
    die 'Usage: tools/package.sh NAME VERSION EPOCH OUT [BIN_PATH]'
name=$1 version=$2 epoch=$3 out=$4
bin=${5-}
case $name in ''|[!a-z]*|*[!a-z0-9_]*) die 'NAME must be snake_case';; esac
case $version in ''|[!0-9]*|*[!A-Za-z0-9._+-]*) die 'Invalid VERSION';; esac
case $epoch in ''|*[!0-9]*) die 'EPOCH must be an integer Unix timestamp';; esac
[ -n "$out" ] || die 'OUT cannot be empty'
if [ "$#" -eq 5 ]; then
    [ -s "$bin" ] && [ -f "$bin" ] || die "Missing or empty binary: $bin"
fi

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
security_doc=.github/SECURITY.md
if [ ! -e "$root/$security_doc" ] && [ ! -L "$root/$security_doc" ]; then
    security_doc=SECURITY.md
fi
docs="LICENSE README.md $security_doc CHANGELOG.md"
for doc in $docs; do
    [ -s "$root/$doc" ] && [ -f "$root/$doc" ] && [ ! -L "$root/$doc" ] ||
        die "Missing or invalid required document: $doc"
done

suffix=${PACKAGE_SUFFIX-${bin:+linux-x64}}
case $suffix in [!A-Za-z0-9]*|*[!A-Za-z0-9._-]*) die 'Invalid PACKAGE_SUFFIX';; esac
release="$name-$version${suffix:+-$suffix}"
archive="$release.tar.gz"
mkdir -p -- "$out"
out=$(CDPATH= cd -- "$out" && pwd)
stage="$out/.package-$$"
(umask 077; mkdir -- "$stage")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 1' HUP INT TERM
payload="$stage/$release"
mkdir -- "$payload"
for doc in $docs; do cp -- "$root/$doc" "$payload/"; done
printf '%s\n' "$version" > "$payload/VERSION"

if [ -n "$bin" ]; then
    mkdir -- "$payload/bin"
    cp -- "$bin" "$payload/bin/$name"
else
    [ -f "$root/v.mod" ] && [ -d "$root/examples" ] ||
        die 'A source release needs v.mod and examples/'
    (
        cd "$root"
        cp -- v.mod "$payload/"
        if [ -f "$name.v" ]; then
            cp -- "$name.v" "$payload/"
            find . \( -path './.*' -o -name '.package-*' -o -path ./tools -o -path ./dist -o -path ./tests \) -prune \
                -o -type f \( -name '*.v' -o -name '*.h' \) ! -name '*_test.v' ! -path "./$name.v" \
                -exec cp --parents -t "$payload" -- {} +
            if [ -d profiles ]; then
                find profiles -type f -name '*.toml' -exec cp --parents -t "$payload" -- {} +
            fi
        elif [ -d "$name" ]; then
            find "$name" examples -type f -name '*.v' -exec cp --parents -t "$payload" -- {} +
        else
            die "A source release needs $name.v or $name/"
        fi
    )
fi

(
    cd "$payload"
    find . -type d -exec chmod 0755 {} +
    find . -type f -exec chmod 0644 {} +
    if [ -n "$bin" ]; then chmod 0755 "bin/$name"; fi
    find . -type f -print0 > "$stage/paths"
    sort -z "$stage/paths" > "$stage/paths.sorted"
    xargs -0 sha256sum -- < "$stage/paths.sorted" > SHA256SUMS
    chmod 0644 SHA256SUMS
    sha256sum --strict -c SHA256SUMS
    find . -exec touch -h -d "@$epoch" -- {} +
)
(
    cd "$stage"
    # Separate commands so a failed tar cannot publish a successful gzip stream.
    tar --sort=name --format=gnu --owner=0 --group=0 --numeric-owner \
        --mtime="@$epoch" -cf "$release.tar" -- "$release"
    gzip -n -9 < "$release.tar" > "$archive"
    chmod 0644 "$archive"
    gzip -t -- "$archive"
    sha256sum -- "$archive" > SHA256SUMS
    chmod 0644 SHA256SUMS
    sha256sum --strict -c SHA256SUMS
)
mv -fT -- "$stage/$archive" "$out/$archive"
mv -fT -- "$stage/SHA256SUMS" "$out/SHA256SUMS"
