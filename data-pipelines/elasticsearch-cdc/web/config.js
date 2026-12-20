// The one place the UI learns where the backend is.
// Every backend (dotnet, go, python) MUST listen on this port: see ../api-spec.md.
window.CDC_CONFIG = {
  apiBaseUrl: "http://localhost:8080",
  // After a write, how long to keep checking search for the change to show up.
  syncTimeoutMs: 15000,
  syncPollMs: 250,
};
