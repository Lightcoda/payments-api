path "database/creds/flask-app" {
  capabilities = ["read"]
}
path "transit/encrypt/pan-encryption-b" {
  capabilities = ["update"]
}
path "transit/decrypt/pan-encryption-b" {
  capabilities = ["update"]
}
