# Sourced by run.sh: defines `tlc`, fetching TLC 1.7.4 (checked by sha256) into ~/.cache/switchboard-verify when missing.
# Needs Java 11 or later (JAVA, else java on PATH).
TLC_VERSION=1.7.4
TLC_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
jar=${TLA2TOOLS:-${XDG_CACHE_HOME:-$HOME/.cache}/switchboard-verify/tla2tools-$TLC_VERSION.jar}
if [ ! -f "$jar" ]; then
	mkdir -p "$(dirname "$jar")"
	curl -fsSL -o "$jar.part" "https://github.com/tlaplus/tlaplus/releases/download/v$TLC_VERSION/tla2tools.jar"
	echo "$TLC_SHA256  $jar.part" | sha256sum -c - >/dev/null
	mv "$jar.part" "$jar"
fi
tlc() {
	meta=$(mktemp -d)
	"${JAVA:-java}" -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -metadir "$meta" "$@"
	rc=$?
	rm -rf "$meta"
	return $rc
}
