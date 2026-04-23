#include <iostream>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono> 
#include <vector>
#include <string>

using namespace std;

struct Order {
    int id;
    int quantity;
    double price;
};

// Глобальні об'єкти синхронізації
queue<Order> order_queue;
mutex queue_mtx;
condition_variable cv_order;

// Відстеження прогресу
atomic<int> processed_count(0);
const int TOTAL_ORDERS_TO_PROCESS = 15;
double final_total_revenue = 0.0;
mutex revenue_mtx; // М'ютекс для захисту підрахунку загального прибутку

// Етап 1: Генерація замовлень (Producer)
void producer(int client_id, int orders_to_generate) {
    for (int i = 0; i < orders_to_generate; ++i) {
        Order order{ client_id * 100 + i, (rand() % 10) + 1, (rand() % 1000) / 10.0 + 5.0 };
        {
            lock_guard<mutex> lock(queue_mtx);
            order_queue.push(order);
            cout << "[Producer " << client_id << "] Created Order #" << order.id << endl;
        }
        cv_order.notify_one(); // Сповіщаємо, що з'явилося замовлення
        this_thread::sleep_for(chrono::milliseconds(100));
    }
}

// Етап 2: Обробка замовлень (Consumer)
void consumer(int worker_id) {
    while (processed_count < TOTAL_ORDERS_TO_PROCESS) {
        unique_lock<mutex> lock(queue_mtx);

        // Чекаємо на замовлення або завершення всієї роботи
        cv_order.wait(lock, [] {
            return !order_queue.empty() || processed_count >= TOTAL_ORDERS_TO_PROCESS;
            });

        if (processed_count >= TOTAL_ORDERS_TO_PROCESS) break;

        if (!order_queue.empty()) {
            Order order = order_queue.front();
            order_queue.pop();
            lock.unlock(); // Звільняємо чергу для інших потоків

            // Імітація складних обчислень
            double order_sum = order.quantity * order.price;
            this_thread::sleep_for(chrono::milliseconds(200));

            {
                lock_guard<mutex> rev_lock(revenue_mtx);
                final_total_revenue += order_sum;
            }

            processed_count++;
            cout << "[Worker " << worker_id << "] Processed Order #" << order.id
                << " (Amount: $" << order_sum << ")" << endl;
        }
    }
}

int main() {
    cout << "--- SYSTEM START: Processing " << TOTAL_ORDERS_TO_PROCESS << " orders ---" << endl;

    // Створюємо потоки клієнтів (Producers)
    vector<thread> producers;
    for (int i = 1; i <= 3; ++i) {
        producers.push_back(thread(producer, i, 5));
    }

    // Створюємо потоки працівників (Consumers)
    vector<thread> workers;
    for (int i = 1; i <= 2; ++i) {
        workers.push_back(thread(consumer, i));
    }

    // Очікуємо завершення всіх потоків
    for (auto& p : producers) p.join();
    for (auto& w : workers) w.join();


    // Етап 3: Фінальний звіт (Reporting)
    cout << "\n===============================" << endl;
    cout << "       FINAL SYSTEM REPORT     " << endl;
    cout << "===============================" << endl;
    cout << "Total Orders Processed: " << processed_count << endl;
    cout << "Total Revenue Generated: $" << final_total_revenue << endl;
    cout << "Status: Success" << endl;
    cout << "===============================" << endl;

    return 0;
}
