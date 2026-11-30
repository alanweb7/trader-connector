SERVICE_KEY_HEADER = "x-connector-key"
def service_key_ok(provided: Optional[str]) -> bool:
    Compara a `X-Connector-Key` enviada com a env CONNECTOR_API_KEY.
    expected = os.getenv("CONNECTOR_API_KEY", "").strip()
    return provided and provided.strip().lower() == expected.lower()