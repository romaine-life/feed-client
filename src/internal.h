// What the package's files share, and what its tests reach past the header for.
#ifndef FEED_INTERNAL_H
#define FEED_INTERNAL_H

#include "feed.h"
#include "gotext.h"

// A str as printf's "%.*s" takes it.
#define FEED_S(s) (int)(s).len, (s).ptr

#endif
