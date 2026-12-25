"""Files in the arguments and results of functions.

https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md
"""

from holon.ext.files._client import downloads
from holon.ext.files._file import Accept, File, MaxSize

__all__ = ["Accept", "File", "MaxSize", "downloads"]
