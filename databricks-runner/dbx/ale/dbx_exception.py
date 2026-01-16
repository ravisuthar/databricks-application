class DbxRunnerException(Exception):
    """Exception class from which every exception in this library will derive.
    It enables other projects using this library to catch all errors coming
    from the library with a single "except" statement
    """
    pass

class BadUserInputException(DbxRunnerException):
    """A specific error"""
    pass

class ConfigurationException(DbxRunnerException):
    """A specific error"""
    pass

class FileUploadException(Exception):
    """Exception raised for errors during file upload."""
    pass