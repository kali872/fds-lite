import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Scanner;

/**
 * Interactive CLI API for searching and replaying FDS transaction records.
 *
 * Search modes:
 *  1) exact transaction type
 *  2) rule violation category (0 = no rule violation, 1..4 = each rule)
 *  3) replay the bundled PaySim sample files into MySQL
 */
public class API {
    private static final String DB_URL = env(
            "DB_URL",
            "jdbc:mysql://mysql:3306/fds_lite?useSSL=false&serverTimezone=Asia/Seoul&allowPublicKeyRetrieval=true"
    );
    private static final String DB_USER = env("DB_USER", "fds");
    private static final String DB_PASSWORD = env("DB_PASSWORD", "");

    private static final String[] SELECT_COLUMNS = {
            "step", "type", "amount", "nameOrig", "oldbalanceOrg",
            "newbalanceOrig", "nameDest", "oldbalanceDest",
            "newbalanceDest", "isFraud", "isFlaggedFraud",
            "isFullTransferAttempt", "isAmountSurge",
            "isRepeatedTransaction", "isHighRiskType"
    };

    private static final String[] RULE_COLUMNS = {
            null,
            "isFullTransferAttempt",
            "isAmountSurge",
            "isRepeatedTransaction",
            "isHighRiskType"
    };

    private static final String[] RULE_NAMES = {
            "규칙 위배 없음",
            "전액 이체 시도",
            "금액 급증",
            "반복 거래",
            "고위험 유형"
    };

    private static final String SELECT_PREFIX =
            "SELECT " + String.join(", ", SELECT_COLUMNS) + " FROM TradeData ";

    private static final String INSERT_SQL = """
            INSERT INTO TradeData (
                step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig,
                nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud,
                isFullTransferAttempt, isAmountSurge, isRepeatedTransaction, isHighRiskType
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String[] PAYSIM_FILES = {
            "data/paysim-part-1.txt",
            "data/paysim-part-2.txt",
            "data/paysim-part-3.txt"
    };

    public static void main(String[] args) {
        if (DB_PASSWORD.isBlank()) {
            System.err.println("DB_PASSWORD 환경 변수가 설정되지 않았습니다.");
            System.exit(1);
        }

        try (Scanner scanner = new Scanner(System.in);
             Connection connection = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {

            System.out.println("========================================");
            System.out.println("       FDS-Lite Transaction API");
            System.out.println("========================================");
            System.out.println("MySQL 연결 성공");

            boolean running = true;
            while (running) {
                printMenu();
                String menu = scanner.nextLine().trim();

                switch (menu) {
                    case "1" -> searchByType(connection, scanner);
                    case "2" -> searchByRule(connection, scanner);
                    case "3" -> replayPaySimData(connection, scanner);
                    case "0" -> running = false;
                    default -> System.out.println("올바른 메뉴 번호를 입력하세요.");
                }
                System.out.println();
            }

            System.out.println("API를 종료합니다.");
        } catch (SQLException e) {
            System.err.println("MySQL 연결 또는 조회 중 오류가 발생했습니다: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void printMenu() {
        System.out.println("----------------------------------------");
        System.out.println("1. 거래 유형(type)으로 검색");
        System.out.println("2. 규칙 위배 여부로 검색");
        System.out.println("3. PaySim 샘플 데이터 단계별 입력");
        System.out.println("0. 종료");
        System.out.print("메뉴 선택: ");
    }

    private static void searchByType(Connection connection, Scanner scanner) throws SQLException {
        System.out.print("검색할 거래 유형을 입력하세요 (예: PAYMENT, TRANSFER, CASH_OUT): ");
        String type = scanner.nextLine().trim();

        if (type.isEmpty()) {
            System.out.println("거래 유형을 입력해야 합니다.");
            return;
        }

        String sql = SELECT_PREFIX + "WHERE type = ? ORDER BY step";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, type);
            executeAndPrint(statement);
        }
    }

    private static void searchByRule(Connection connection, Scanner scanner) throws SQLException {
        System.out.println("0. 규칙 위배 없음 (네 규칙 모두 0)");
        for (int i = 1; i <= 4; i++) {
            System.out.println(i + ". " + RULE_NAMES[i]);
        }
        System.out.print("검색할 규칙 번호: ");

        String input = scanner.nextLine().trim();
        final int rule;
        try {
            rule = Integer.parseInt(input);
        } catch (NumberFormatException e) {
            System.out.println("0부터 4까지의 정수를 입력하세요.");
            return;
        }

        if (rule < 0 || rule > 4) {
            System.out.println("0부터 4까지의 정수를 입력하세요.");
            return;
        }

        String condition;
        if (rule == 0) {
            condition = "isFullTransferAttempt = 0"
                    + " AND isAmountSurge = 0"
                    + " AND isRepeatedTransaction = 0"
                    + " AND isHighRiskType = 0";
        } else {
            condition = RULE_COLUMNS[rule] + " = 1";
        }

        String sql = SELECT_PREFIX + "WHERE " + condition + " ORDER BY step";
        System.out.println("검색 조건: " + RULE_NAMES[rule]);
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            executeAndPrint(statement);
        }
    }

    /**
     * Each selection of menu 3 imports exactly one source file.
     * Progress is persisted in MySQL so that it survives API container restarts.
     * A single transaction commits both the imported records and the progress counter.
     */
    private static void replayPaySimData(Connection connection, Scanner scanner) {
        try {
            try (java.sql.Statement statement = connection.createStatement()) {
                statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS ApiSampleImportProgress (
                            progressId INT PRIMARY KEY,
                            completedParts INT NOT NULL DEFAULT 0
                        )
                        """);
                statement.executeUpdate("""
                        INSERT INTO ApiSampleImportProgress (progressId, completedParts)
                        VALUES (1, 0) ON DUPLICATE KEY UPDATE progressId = progressId
                        """);
            }

            int completed;
            try (java.sql.Statement statement = connection.createStatement();
                 ResultSet result = statement.executeQuery(
                         "SELECT completedParts FROM ApiSampleImportProgress WHERE progressId = 1")) {
                result.next();
                completed = result.getInt(1);
            }
            System.out.printf("현재 임시 데이터 입력: %d/3개 입력%n", completed);
            if (completed >= PAYSIM_FILES.length) {
                System.out.println("모든 임시 데이터 파일의 입력이 완료되었습니다.");
                return;
            }

            int part = completed + 1;
            Path path = Path.of(PAYSIM_FILES[completed]);
            System.out.printf("이번 입력 대상: %s (%d/3번째 파일)%n", path.getFileName(), part);
            if (!Files.isRegularFile(path)) {
                System.err.println("데이터 파일을 찾을 수 없습니다: " + path.toAbsolutePath());
                return;
            }

            boolean previousAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                // Lock progress until both the records and the counter have been committed.
                try (PreparedStatement lock = connection.prepareStatement(
                        "SELECT completedParts FROM ApiSampleImportProgress WHERE progressId = 1 FOR UPDATE");
                     ResultSet result = lock.executeQuery()) {
                    result.next();
                    int current = result.getInt(1);
                    if (current != completed) {
                        connection.rollback();
                        System.out.println("다른 API 실행에서 입력 상태가 변경되었습니다. 다시 선택하세요.");
                        return;
                    }
                }

                int inserted = 0;
                try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
                     PreparedStatement insert = connection.prepareStatement(INSERT_SQL)) {
                    String line;
                    int lineNumber = 0;
                    while ((line = reader.readLine()) != null) {
                        lineNumber++;
                        String trimmed = line.trim();
                        if (trimmed.isEmpty() || trimmed.startsWith("#")) continue;
                        try {
                            bindPaySimRecord(insert, trimmed);
                            insert.executeUpdate();
                            inserted++;
                        } catch (SQLException | IllegalArgumentException e) {
                            throw new IllegalArgumentException(path.getFileName() + " "
                                    + lineNumber + "행: " + e.getMessage(), e);
                        }
                    }
                }

                try (PreparedStatement update = connection.prepareStatement(
                        "UPDATE ApiSampleImportProgress SET completedParts = ? WHERE progressId = 1")) {
                    update.setInt(1, part);
                    update.executeUpdate();
                }
                connection.commit();
                System.out.printf("[%s] %d건 즉시 입력 완료%n", path.getFileName(), inserted);
                System.out.printf("현재 임시 데이터 입력: %d/3개 입력%n", part);
            } catch (IOException | SQLException | IllegalArgumentException e) {
                connection.rollback();
                System.err.println("입력 실패 (이번 파일의 입력은 취소됨): " + e.getMessage());
            } finally {
                connection.setAutoCommit(previousAutoCommit);
            }
        } catch (SQLException e) {
            System.err.println("임시 데이터 입력 상태 확인 실패: " + e.getMessage());
        }
    }

    private static void bindPaySimRecord(PreparedStatement statement, String line)
            throws SQLException {
        String[] fields = line.split(",", -1);
        if (fields.length != 15) {
            throw new IllegalArgumentException(
                    "필드 개수는 15개여야 합니다. 실제 필드 수: " + fields.length
            );
        }

        statement.setInt(1, Integer.parseInt(fields[0].trim()));
        statement.setString(2, fields[1].trim());
        statement.setDouble(3, Double.parseDouble(fields[2].trim()));
        statement.setString(4, fields[3].trim());
        statement.setDouble(5, Double.parseDouble(fields[4].trim()));
        statement.setDouble(6, Double.parseDouble(fields[5].trim()));
        statement.setString(7, fields[6].trim());
        statement.setDouble(8, Double.parseDouble(fields[7].trim()));
        statement.setDouble(9, Double.parseDouble(fields[8].trim()));
        statement.setInt(10, Integer.parseInt(fields[9].trim()));
        statement.setInt(11, Integer.parseInt(fields[10].trim()));

        // The four rule flags are stored in the source files as columns 12-15.
        for (int parameterIndex = 12; parameterIndex <= 15; parameterIndex++) {
            int flag = Integer.parseInt(fields[parameterIndex - 1].trim());
            if (flag != 0 && flag != 1) {
                throw new IllegalArgumentException(
                        "규칙 위배 속성은 0 또는 1이어야 합니다. 필드 "
                                + parameterIndex + ": " + flag
                );
            }
            statement.setInt(parameterIndex, flag);
        }
    }

    private static void executeAndPrint(PreparedStatement statement) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery()) {
            int count = 0;
            while (resultSet.next()) {
                count++;
                System.out.println();
                System.out.println("========== 거래 " + count + " ==========");
                System.out.printf("step                  : %d%n", resultSet.getInt("step"));
                System.out.printf("type                  : %s%n", resultSet.getString("type"));
                System.out.printf("amount                : %.2f%n", resultSet.getDouble("amount"));
                System.out.printf("nameOrig              : %s%n", resultSet.getString("nameOrig"));
                System.out.printf("oldbalanceOrg         : %.2f%n", resultSet.getDouble("oldbalanceOrg"));
                System.out.printf("newbalanceOrig        : %.2f%n", resultSet.getDouble("newbalanceOrig"));
                System.out.printf("nameDest              : %s%n", resultSet.getString("nameDest"));
                System.out.printf("oldbalanceDest        : %.2f%n", resultSet.getDouble("oldbalanceDest"));
                System.out.printf("newbalanceDest        : %.2f%n", resultSet.getDouble("newbalanceDest"));
                System.out.printf("isFraud               : %d%n", resultSet.getInt("isFraud"));
                System.out.printf("isFlaggedFraud         : %d%n", resultSet.getInt("isFlaggedFraud"));
                System.out.printf("isFullTransferAttempt : %d%n", resultSet.getInt("isFullTransferAttempt"));
                System.out.printf("isAmountSurge         : %d%n", resultSet.getInt("isAmountSurge"));
                System.out.printf("isRepeatedTransaction : %d%n", resultSet.getInt("isRepeatedTransaction"));
                System.out.printf("isHighRiskType        : %d%n", resultSet.getInt("isHighRiskType"));
            }

            if (count == 0) {
                System.out.println("검색 결과가 없습니다.");
            } else {
                System.out.println();
                System.out.println("총 " + count + "건의 거래를 찾았습니다.");
            }
        }
    }

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null ? fallback : value;
    }
}
