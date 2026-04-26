# Change '8.0' to '9.0' on these two lines
FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src
COPY ["MaintenanceWorker.csproj", "./"]
RUN dotnet restore "MaintenanceWorker.csproj"
COPY . .
RUN dotnet publish "MaintenanceWorker.csproj" -c Release -o /app/publish

FROM mcr.microsoft.com/dotnet/runtime:9.0
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "MaintenanceWorker.dll"]