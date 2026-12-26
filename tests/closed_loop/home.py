"""pyiceberg's files on disk, under the addresses they would have elsewhere."""

from pyiceberg.io.pyarrow import PyArrowFileIO

HOME = {"root": "", "at": ""}


def local(uri):
    at = HOME["at"]
    return "file://" + HOME["root"] + uri[len(at):] if uri.startswith(at + "/") else uri


class Mapped(PyArrowFileIO):
    def new_input(self, location):
        f = super().new_input(local(location))
        f._location = location
        return f

    def new_output(self, location):
        f = super().new_output(local(location))
        f._location = location
        return f

    def delete(self, location):
        super().delete(local(location))
