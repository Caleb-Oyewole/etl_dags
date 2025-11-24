#!/bin/bash
# Set password encryption to md5 for pgAdmin4 compatibility
psql -U user -d postgres -c "ALTER SYSTEM SET password_encryption = 'md5';"
psql -U user -d postgres -c "ALTER USER user WITH PASSWORD 'password';"
psql -U user -d postgres -c "SELECT pg_reload_conf();"
