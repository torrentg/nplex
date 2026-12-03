#include "user.hpp"
#include "match.h"

bool nplex::user_t::is_authorized(std::uint8_t mode, const char *key) const
{
    if (!key || !mode)
        return false;

    if (permissions.empty())
        return false;

    bool authorized = false;

    for (const auto &acl : permissions)
    {
        if (!glob_match(key, acl.pattern.c_str()))
            continue;

        // First matching ACL wins; require ALL requested operations to be allowed.
        authorized = ((mode & acl.mode) == mode);
        break;
    }

    return authorized;
}
