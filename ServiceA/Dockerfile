FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
WORKDIR /app

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ServiceA/ServiceA.csproj ServiceA/
COPY Shared.Telemetry/Shared.Telemetry.csproj Shared.Telemetry/
COPY Shared.Messaging/Shared.Messaging.csproj Shared.Messaging/
COPY Shared.Outbox/Shared.Outbox.csproj Shared.Outbox/
RUN dotnet restore ServiceA/ServiceA.csproj

COPY ServiceA/ ServiceA/
COPY Shared.Telemetry/ Shared.Telemetry/
COPY Shared.Messaging/ Shared.Messaging/
COPY Shared.Outbox/ Shared.Outbox/
RUN dotnet publish ServiceA/ServiceA.csproj -c Release -o /app/publish --no-restore

FROM base AS final
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "ServiceA.dll"]
