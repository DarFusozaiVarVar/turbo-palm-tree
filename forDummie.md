# Docker image
docker build --no-cache -t fastapi-poetry-exported .
# Docker container 
docker run --rm -t -p 8000:8000 --name kega_python fastapi-poetry-exported:latest
docker run --rm -t -p 8000:8000 -v $(pwd)/logs:/app/logs --name kega_python fastapi-poetry-exported:latest
# Проверка локально с UVICORN
poetry run uvicorn simpleServer:app --reload

docker build -t my-custom-postgres .     

docker run --name my-postgres-container -p 5433:5432 -v custom_pg_data:/var/lib/postgresql/18/docker -d my-custom-postgres:latest

# psql from Docker
- docker exec -it my-custom-postgres psql -U admin -d demo_db -c "SELECT * FROM users;"

# For CMD 
    set PGPASSWORD=secretpassword
    psql -h localhost -p 5433 -U admin -d demo_db -c "SELECT * FROM users;"

# Where could I find volumes in docker
    \\wsl.localhost\docker-desktop\mnt\docker-desktop-disk\data\docker\volumes 

# for postgres connect pgadmin in docker 
Host name/address:    [Имя_сервиса_из_compose]
Port:                 5432
Maintenance database: demo_db
Username:             admin
Password:             [Ваш_пароль]

# Docker with recreate
docker compose build --no-cache http-server-1 http-server-2 
docker compose up -d --force-recreate

# grpc interfaces with custom package path
poetry run python -m grpc_tools.protoc "-Igrpc/custom/path=$((Get-Location).Path)/../protos" --python_out=. --grpc_python_out=. "$((Get-Location).Path)/../protos/route_guide.proto"

# replication of etcd node death
docker compose kill etcd-1
or 
docker compose down etcd-1

# etcdctl how to see leader through member list
etcdctl member list -w table
etcdctl endpoint status --cluster -w table