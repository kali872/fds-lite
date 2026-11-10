FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/target/transaction-api.jar /app/transaction-api.jar
COPY data ./data
ENTRYPOINT ["java", "-jar", "/app/transaction-api.jar"]
