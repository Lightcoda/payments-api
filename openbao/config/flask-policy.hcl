path "database/creds/flask-app" {
  capabilities = ["read"]
}
path "transit/encrypt/pan-encryption" {
  capabilities = ["update"]
}
path "transit/decrypt/pan-encryption" {
  capabilities = ["update"]
}