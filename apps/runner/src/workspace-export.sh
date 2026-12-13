set -eu
cd "$1"
manifest=$2
shift 2
[ ! -L workspace ]
if [ ! -e workspace ]; then
    mkdir workspace
fi
[ -d workspace ]
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
listing="$scratch/$manifest"
mkdir -p "$(dirname "$listing")"
find workspace \( -name "$1" -o -name "$2" -o -name "$3" \
    -o -name "$4" -o -name "$5" \) -prune -o -type f -print0 > "$scratch/found"
LC_ALL=C sort -z "$scratch/found" > "$listing"

# GNU tar can omit an unreadable or unrepresentable member and still write
# the listing and trailer. The worker checks that both arrived intact.
status=0
tar --format=ustar --null --no-recursion -c -f - -T "$listing" \
    -C "$scratch" "$manifest" 2>/dev/null || status=$?
[ "$status" -le 2 ]
