import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class OrderProcessingService {

    private final ExecutorService executor;
    private final Map<String, Product> inventory;
    private final Random random;

    public OrderProcessingService() {
        this.executor = Executors.newFixedThreadPool(10);
        this.inventory = initializeInventory();
        this.random = new Random();
    }

    private Map<String, Product> initializeInventory() {
        Map<String, Product> inv = new HashMap<>();
        inv.put("PROD001", new Product("PROD001", "Ноутбук", 150000.0, 10));
        inv.put("PROD002", new Product("PROD002", "Мышь", 3500.0, 50));
        inv.put("PROD003", new Product("PROD003", "Клавиатура", 8500.0, 30));
        inv.put("PROD004", new Product("PROD004", "Монитор", 85000.0, 15));
        inv.put("PROD005", new Product("PROD005", "Наушники", 12000.0, 25));
        return inv;
    }

    // --------------------------------------------------
    // 1. ПРОВЕРКА НАЛИЧИЯ ТОВАРА
    // --------------------------------------------------
    public CompletableFuture<Product> checkProductAvailability(Order order) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Проверка наличия товара...%n", order.getOrderId());
                Thread.sleep(1000);

                Product product = inventory.get(order.getProductId());
                if (product == null) {
                    throw new RuntimeException("Товар " + order.getProductId() + " не найден");
                }
                if (product.getStockQuantity() < order.getQuantity()) {
                    throw new RuntimeException("Недостаточно товара на складе");
                }

                System.out.printf("[%s] Товар найден: %s%n", order.getOrderId(), product);
                return product;

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    // --------------------------------------------------
    // 2. РАСЧЕТ ЦЕНЫ
    // --------------------------------------------------
    public CompletableFuture<Double> calculatePrice(Order order, Product product) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Расчет стоимости...%n", order.getOrderId());
                Thread.sleep(500);

                double base = product.getPrice() * order.getQuantity();
                if (order.getQuantity() > 5) base *= 0.9; // скидка 10%
                double total = base * 1.12;              // налог 12%

                System.out.printf("[%s] Стоимость с учетом налога: %.2f₸%n",
                        order.getOrderId(), total);

                return total;

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    // --------------------------------------------------
    // 3. ОБРАБОТКА ПЛАТЕЖА
    // --------------------------------------------------
    public CompletableFuture<Boolean> processPayment(Order order, double amount) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Обработка платежа на сумму %.2f₸...%n",
                        order.getOrderId(), amount);

                Thread.sleep(2000);

                if (random.nextInt(10) == 0) {
                    throw new RuntimeException("Payment failed");
                }

                System.out.printf("[%s] Платеж успешен%n", order.getOrderId());
                return true;

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    // --------------------------------------------------
    // 4. РЕЗЕРВИРОВАНИЕ ТОВАРА
    // --------------------------------------------------
    public CompletableFuture<Void> reserveProduct(Order order, Product product) {
        return CompletableFuture.runAsync(() -> {
            try {
                System.out.printf("[%s] Резервирование товара %s...%n",
                        order.getOrderId(), product.getName());

                Thread.sleep(800);

                System.out.printf("[%s] Товар зарезервирован%n", order.getOrderId());

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    // --------------------------------------------------
    // 5. УВЕДОМЛЕНИЕ КЛИЕНТА
    // --------------------------------------------------
    public CompletableFuture<Void> sendNotification(Order order, boolean success, double amount) {
        return CompletableFuture.runAsync(() -> {
            try {
                System.out.printf("[%s] Отправка уведомления на %s...%n",
                        order.getOrderId(), order.getCustomerEmail());
                Thread.sleep(1000);

                if (success) {
                    System.out.printf("[%s] Уведомление отправлено: Заказ успешно оформлен!%n",
                            order.getOrderId());
                } else {
                    System.out.printf("[%s] Уведомление отправлено: Ошибка оформления заказа%n",
                            order.getOrderId());
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    // ==================================================
    // ===========   ГЛАВНЫЙ КОНВЕЙЕР ЗАКАЗА   ===========
    // ==================================================
    public CompletableFuture<OrderResult> processOrder(Order order) {

        System.out.printf("%n=== Начало обработки заказа %s ===%n", order.getOrderId());
        long startTime = System.currentTimeMillis();

        return checkProductAvailability(order)

                .thenCompose(product -> {

                    CompletableFuture<Double> priceFuture = calculatePrice(order, product);

                    CompletableFuture<Boolean> paymentFuture = priceFuture
                            .thenCompose(price -> processPayment(order, price));

                    CompletableFuture<Void> reserveFuture = paymentFuture
                            .thenCompose(paid -> reserveProduct(order, product));

                    return priceFuture.thenCombine(reserveFuture, (price, v) -> price);
                })

                .thenCompose(finalPrice ->
                        sendNotification(order, true, finalPrice)
                                .thenApply(v -> new OrderResult(
                                        order.getOrderId(),
                                        true,
                                        "Заказ успешно обработан",
                                        finalPrice
                                ))
                )

                .orTimeout(10, TimeUnit.SECONDS)

                .handle((result, ex) -> {
                    if (ex != null) {
                        return new OrderResult(
                                order.getOrderId(),
                                false,
                                ex.getMessage(),
                                0
                        );
                    }
                    return result;
                })

                .whenComplete((result, ex) -> {
                    long duration = System.currentTimeMillis() - startTime;

                    if (result.isSuccess()) {
                        System.out.printf("[%s] ✓ Заказ успешно обработан за %d мс%n",
                                order.getOrderId(), duration);
                    } else {
                        System.out.printf("[%s] ✗ Ошибка обработки: %s%n",
                                order.getOrderId(), result.getMessage());
                    }
                });
    }

    // ==================================================
    // ========== ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА СПИСКА =========
    // ==================================================
    public CompletableFuture<List<OrderResult>> processMultipleOrders(List<Order> orders) {

        System.out.println("\n╔══════════════════════════════════════════════╗");
        System.out.println("║         ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА ЗАКАЗОВ       ║");
        System.out.println("╚══════════════════════════════════════════════╝");

        long start = System.currentTimeMillis();

        List<CompletableFuture<OrderResult>> futures =
                orders.stream().map(this::processOrder).collect(Collectors.toList());

        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(v ->
                        futures.stream().map(CompletableFuture::join).collect(Collectors.toList())
                )
                .whenComplete((list, ex) -> {
                    long duration = System.currentTimeMillis() - start;
                    System.out.printf("%nОбщее время обработки: %d мс%n", duration);
                });
    }

    public void shutdown() {
        executor.shutdown();
    }
}
