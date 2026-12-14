/^[ ]*@CODEX_MOUNT@$/ {
    path = ENVIRON["CODEX_HOST_DIR"]
    if (path != "") {
        if (path ~ /[\r\n]/) exit 1
        gsub(/'/, "''", path)
        print "    extraMounts:"
        printf "      - hostPath: '%s'\n", path
        print "        containerPath: /mnt/codex"
    }
    next
}
{ sub(/@HTTP_PORT@/, ENVIRON["HTTP_PORT"]); print }
