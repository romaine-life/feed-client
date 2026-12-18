// ix/feed-client's doors (kb ix-doors-declared-in-c-generated-at-build; ix/decl's decl_doors.h): what it reaches
// outside ix. The build makes the only code that calls it (<feed_doors.h>), and ix.exe says it in its record.
#define FEED_DOORS(IN, OUT, KEEPS)                                                                                 \
    OUT(ntfy, "https://ntfy.home.romaine.life", DECL_DOOR_BY_TOKEN | DECL_DOOR_BOOTSTRAP,                          \
        "the house's feeds: a program's activity published to its ntfy topic from its outbox, and a topic's "      \
        "stream followed, with the ntfy token the PC was given; until ix's own log of what changed replaces them") \
    KEEPS(outbox, disk, "a program's dispatches waiting to be sent, in its outbox folder")
