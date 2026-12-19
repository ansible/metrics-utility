import io
import os


class CsvFileSplitter(io.StringIO):
    """Helper for writing big data into multiple files splitted by size.
    Expects data written in CSV format (first line is header)
    Could be called from function decorated by @register (see Collector).
    :param max_file_size: rotate the file after this many characters have been written
    """

    def __init__(self, filespec=None, max_file_size=200 * 1048576, *args, **kwargs):
        self.max_file_size = max_file_size
        self.filespec = filespec
        self.files = []
        self.currentfile = None
        self.header = None
        self.counter = 0
        self._header_parts = None
        self._header_complete = False

        self.cycle_file()

    def cycle_file(self):
        """Closes current file, opens new one and writes CSV header"""
        if self.currentfile:
            self.currentfile.close()

        self.counter = 0
        fname = f'{self.filespec}_split{len(self.files)}'
        self.currentfile = open(fname, 'w', encoding='utf-8')
        self.files.append(fname)
        if self.header is not None:
            self.counter += self.currentfile.write(f'{self.header}\n')

    def file_list(self, keep_empty=False):
        """Returns list of written files"""
        self.currentfile.close()

        # A first line without a trailing newline is still the header.
        if self.header is None and self._header_parts is not None:
            self.header = ''.join(self._header_parts)
            self._header_complete = True

        # Check for an empty dump
        if not keep_empty and (self.header is None or len(self.header) + 1 == self.counter):
            os.remove(self.files[-1])
            self.files = self.files[:-1]

        # If we only have one file, remove the suffix
        if len(self.files) == 1:
            filename = self.files.pop()
            new_filename = filename.replace('_split0', '')
            os.rename(filename, new_filename)
            self.files.append(new_filename)

        return self.files

    def write(self, s):
        """Writes to file and creates new one if file exceedes threshold"""
        if s == '':
            return

        if self.header and self._header_parts is None:
            # Header was supplied externally (e.g. by _csv_file_writer).
            self._header_complete = True
        elif not self._header_complete:
            # Accumulate the first line across chunk boundaries.
            if self._header_parts is None:
                self._header_parts = []
            newline = s.find('\n')
            if newline == -1:
                self._header_parts.append(s)
            else:
                self._header_parts.append(s[:newline])
                self.header = ''.join(self._header_parts)
                self._header_complete = True

        self.counter += self.currentfile.write(s)
        if self.counter >= self.max_file_size and self._header_complete:
            self.cycle_file()
