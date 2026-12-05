"""TLS settings and exclusive ownership of opaque OpenSSL contexts."""
from std.ffi import external_call
from std.memory import OptionalPointer
from mojolt.websockets.aliases import Bytes

comptime TLSHandle = OptionalPointer[UInt8, MutUntrackedOrigin]


def tls_available() -> Bool:
    return external_call["ws_tls_available", Int32]() == 1


def tls_error(handle: TLSHandle = None) -> Error:
    var buffer = Bytes(length=512, fill=0)
    var count = external_call["ws_tls_error", Int32](handle, buffer.unsafe_ptr(), Int32(len(buffer)))
    buffer.resize(max(0, Int(count)), fill=0)
    try:
        return Error(String(from_utf8=buffer[:]))
    except:
        return Error("TLS operation failed; diagnostic is not UTF-8")


def _validate_path(path: String) raises:
    for byte in path.as_bytes():
        if byte == 0:
            raise Error("TLS path contains NUL")


def _validate_versions(minimum: Int, maximum: Int) raises:
    if minimum not in (12, 13) or maximum not in (12, 13) or minimum > maximum:
        raise Error("TLS versions must be 12 or 13 and minimum <= maximum")


struct TLSClientConfig(Copyable, Movable):
    """Verify the certificate chain and hostname; empty CA paths use system trust."""
    var ca_file: String
    var ca_path: String
    var minimum_version: Int
    var maximum_version: Int

    def __init__(out self, ca_file: String = "", ca_path: String = "", *, minimum_version: Int = 12, maximum_version: Int = 13) raises:
        _validate_path(ca_file)
        _validate_path(ca_path)
        _validate_versions(minimum_version, maximum_version)
        self.ca_file = ca_file
        self.ca_path = ca_path
        self.minimum_version = minimum_version
        self.maximum_version = maximum_version


struct TLSServerConfig(Copyable, Movable):
    """Load a PEM certificate chain and its matching private key before serving."""
    var certificate: String
    var private_key: String
    var minimum_version: Int
    var maximum_version: Int

    def __init__(out self, certificate: String, private_key: String, *, minimum_version: Int = 12, maximum_version: Int = 13) raises:
        if not certificate or not private_key:
            raise Error("TLS server requires a certificate and private key")
        _validate_path(certificate)
        _validate_path(private_key)
        _validate_versions(minimum_version, maximum_version)
        self.certificate = certificate
        self.private_key = private_key
        self.minimum_version = minimum_version
        self.maximum_version = maximum_version


struct TLSContext(Movable):
    """Sessions retain the native context until release; the context does not own fd."""
    var handle: TLSHandle

    def __init__(out self, server: Bool, var certificate: String = "", var private_key: String = "", var ca_file: String = "", var ca_path: String = "", minimum_version: Int = 12, maximum_version: Int = 13) raises:
        _validate_path(certificate)
        _validate_path(private_key)
        _validate_path(ca_file)
        _validate_path(ca_path)
        _validate_versions(minimum_version, maximum_version)
        self.handle = external_call["ws_tls_context_new", TLSHandle](
            Int32(server), certificate.as_c_string_span(), private_key.as_c_string_span(),
            ca_file.as_c_string_span(), ca_path.as_c_string_span(), Int32(minimum_version), Int32(maximum_version),
        )
        if not self.handle:
            raise tls_error()

    def __deinit__(deinit self):
        if self.handle:
            external_call["ws_tls_context_free", NoneType](self.handle)

    @staticmethod
    def client(config: TLSClientConfig) raises -> TLSContext:
        return TLSContext(False, ca_file=config.ca_file, ca_path=config.ca_path,
                          minimum_version=config.minimum_version, maximum_version=config.maximum_version)

    @staticmethod
    def server(config: TLSServerConfig) raises -> TLSContext:
        return TLSContext(True, config.certificate, config.private_key,
                          minimum_version=config.minimum_version, maximum_version=config.maximum_version)
