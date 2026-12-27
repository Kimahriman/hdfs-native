from urllib.parse import urlparse

_AUTHORITY_TERMINATORS = "/?#"


def strip_url_prefix(url: str) -> str:
    """Strip a URL scheme and authority without parsing the remainder.

    ``urlparse`` is used only to recognize the prefix. Characters after that
    prefix, including ``?``, ``;``, and ``#``, are returned exactly as supplied.

    Args:
        url: Bare path or URL whose prefix should be removed.

    Returns:
        The original string when it has no scheme or authority. Otherwise, the
        original text following that prefix. An authority without a following
        path yields an empty string.
    """
    parsed = urlparse(url)
    if not parsed.scheme and not parsed.netloc:
        return url

    remainder = url
    if parsed.scheme:
        scheme_prefix = f"{parsed.scheme}:"
        if remainder[: len(scheme_prefix)].lower() != scheme_prefix:
            return url
        remainder = remainder[len(scheme_prefix) :]

    if not remainder.startswith("//"):
        return remainder

    authority = remainder[2:]
    for index, character in enumerate(authority):
        if character in _AUTHORITY_TERMINATORS:
            return authority[index:]
    return ""
