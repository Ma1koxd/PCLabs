package ru.ma1koxd.pc.practice7;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Семафор считает, сколько разрешений сейчас свободно.
 * Представь парковку на два места. Первые две машины занимают по месту.
 * Третья ждёт, пока одна из них уедет. Здесь роль машин выполняют потоки.
 *
 * Если один и тот же SemaphoreHW(2) передать трём потокам, то при вызове
 * acquire() первые два смогут продолжить работу, а третий будет ждать.
 *
 * Разрешение возвращают через release() только после успешного acquire().
 */
public final class SemaphoreHW {

    // Сколько разрешений можно взять прямо сейчас. При выдаче число уменьшается,
    // при возврате увеличивается. AtomicInteger позволяет изменить его атомарно,
    // то есть одним неделимым для других потоков действием.
    private final AtomicInteger permits;

    // Сюда записываются потоки, которым не хватило разрешений. По этой очереди
    // release() находит, кого разбудить. Порядок выдачи разрешений может быть
    // любым: после пробуждения каждый поток сам пытается изменить permits.
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

    public SemaphoreHW(int permits) {
        if (permits < 0) throw new IllegalArgumentException("permits < 0");
        // Начать можно и с нуля. Тогда первый acquire() будет ждать release().
        this.permits = new AtomicInteger(permits);
    }

    public void acquire() throws InterruptedException {
        acquire(1); // Вызов без числа означает «взять одно разрешение».
    }

    // Блокирующий acquire. Потоку нужны сразу все n разрешений.
    // Если есть два, а нужны три, Если нужны три разрешения, а свободны два,
    // этот поток ничего не забирает. Другой поток может взять эти два.
    public void acquire(int n) throws InterruptedException {
        if (n < 0) throw new IllegalArgumentException("n < 0");
        // Сначала пробуем взять разрешения без очереди. При успехе выходим.
        // В этой версии проверка прерывания будет только ниже, в цикле ожидания.
        if (tryAcquire(n)) return;

        Thread current = Thread.currentThread(); // Поток, который вызвал acquire().
        waiters.add(current); // Теперь release() сможет найти его для пробуждения.
        try {
            while (true) {
                // interrupted() проверяет и сбрасывает флаг прерывания текущего
                // потока. Исключение сообщает вызывающему коду, что ожидание прервано.
                if (Thread.interrupted()) throw new InterruptedException();

                // Зачем снова пробовать ПЕРЕД сном? Между первой попыткой и
                // waiters.add(current) другой поток мог уже вернуть разрешение.
                // Тогда нас ещё не было в очереди и никто нас не будил.
                if (tryAcquire(n)) return;

                // Пока взять n разрешений не удалось, приостанавливаем поток.
                // Если unpark(current) пришёл прямо перед park(), сигнал сохранится
                // и park() сразу вернётся. park() может вернуться и без сигнала.
                // В обоих случаях цикл заново проверит прерывание и наличие мест.
                LockSupport.park(this);
            }
        } finally {
            // Сюда попадём и при return, и при InterruptedException.
            // Поток закончил ожидание, поэтому следующие release() могут его пропустить.
            waiters.remove(current);
        }
    }

    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    // Пробуем взять n разрешений. При нехватке сразу возвращаем false.
    public boolean tryAcquire(int n) {
        if (n < 0) throw new IllegalArgumentException("n < 0");

        while (true) {
            int current = permits.get(); // Сколько свободно в момент чтения.
            if (current < n) return false; // На весь запрос не хватает. Ничего не списали.

            // CAS означает «сравнить и заменить» и эти операции выполняются одним шагом.
            // Если в permits всё ещё лежит current, записываем current - n и получаем true.
            // Если значение уже другое, получаем false и повторяем попытку.
            // Допустим, А и Б прочитали 1 и оба хотят взять последнее место.
            // А первым заменил 1 на 0. У Б сравнение с 1 теперь даст false.
            // Б вернётся в начало цикла, перечитает счётчик и увидит 0,
            // если за это время никто не успел вернуть место.
            if (permits.compareAndSet(current, current - n)) {
                return true; // Счётчик уже уменьшен, разрешения получены.
            }
        }
    }

    public void release() {
        release(1); // Вернуть одно разрешение.
    }

    public void release(int n) {
        if (n < 0) throw new IllegalArgumentException("n < 0");

        // Сначала атомарно прибавляем n. Если два потока одновременно вернут
        // по одному разрешению, учтутся оба возврата. Счётчик имеет тип int;
        // при выходе за Integer.MAX_VALUE он переполнится.
        permits.addAndGet(n);
        for (Thread waiter : waiters) {
            // Например, А ждёт три места, Б ждёт одно, а вернули всего одно.
            // Будим обоих, чтобы Б тоже смог попробовать. unpark() лишь даёт
            // потоку возможность продолжить. Разрешения он получает в tryAcquire().
            LockSupport.unpark(waiter);
        }
    }

    public int availablePermits() {
        // Снимок на момент вызова. Пока мы читаем результат, другой поток
        // уже может занять место. Чтобы занять его самому, нужен tryAcquire().
        return permits.get();
    }
}
