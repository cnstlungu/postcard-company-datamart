# Not needed to run this project with dbt. It delivers the project to the
# portable-data-stack-* repos, which build this directory at the tag their
# DATAMART_REF points to and run it on every `docker compose up` with their
# ./dbt/postcard_company bind-mounted at /datamart/postcard_company.
FROM busybox:1.38.0

COPY . /src/postcard_company

# .dockerignore keeps these two out of a local build, but a build from a git
# URL - which is how the stacks build this - does not apply it.
RUN rm -f /src/postcard_company/Dockerfile /src/postcard_company/.dockerignore

# A fingerprint of the project as shipped. The copy runs only when it differs
# from the one the last copy left behind, so moving DATAMART_REF refreshes the
# project, while starting the stack again keeps any edits made there.
RUN cd /src/postcard_company \
 && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 md5sum | md5sum | cut -d ' ' -f 1 > /src/fingerprint \
 && find . -type f | LC_ALL=C sort > /src/manifest

# The copy overwrites the project files, removes files that were shipped in the
# previous version but deleted from this one, and leaves everything else in the
# directory alone - target/, dbt_packages/, logs/ and any model added locally.
COPY <<'EOF' /usr/local/bin/copy-project
#!/bin/sh
set -eu
dest=/datamart/postcard_company
if cmp -s /src/fingerprint "$dest/.datamart-fingerprint"; then
    echo "$dest already holds this version of the project; leaving it alone."
    exit 0
fi
if [ -f "$dest/.datamart-manifest" ]; then
    while IFS= read -r rel; do
        case "$rel" in
            ./*) ;;
            *) continue ;;
        esac
        case "$rel" in
            */../*|*/..) continue ;;
        esac
        if [ ! -e "/src/postcard_company/$rel" ]; then
            rm -f "$dest/$rel"
            dir=$(dirname "$dest/$rel")
            while [ "$dir" != "$dest" ] && [ "$dir" != "/" ]; do
                rmdir "$dir" 2>/dev/null || break
                dir=$(dirname "$dir")
            done
        fi
    done < "$dest/.datamart-manifest"
fi
cp -a /src/postcard_company/. "$dest/"
cp /src/manifest "$dest/.datamart-manifest"
cp /src/fingerprint "$dest/.datamart-fingerprint"
echo "Copied the dbt project into $dest."
EOF

CMD ["sh", "/usr/local/bin/copy-project"]
