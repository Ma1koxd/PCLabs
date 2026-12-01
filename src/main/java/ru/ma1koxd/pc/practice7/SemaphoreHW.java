package ru.ma1koxd.pc.practice7;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Поток берёт разрешение через acquire(), а когда закончит работу,
 * возвращает его через release().
 * Если все разрешения заняты, придётся подождать.
 */
public final class SemaphoreHW {

    // Сколько разрешений сейчас свободно.
    private final AtomicInteger permits;

    // Здесь ждут потоки, которым не хватило разрешений.
    // Так release() знает, кого разбудить.
    // Даже если поток встал в очередь первым, другой может его опередить.
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

    public SemaphoreHW(int permits) {
        if (permits < 0) throw new IllegalArgumentException("permits < 0");
        // Начать можно и с нуля. Тогда первый acquire() подождёт,
        // пока кто-нибудь вернёт разрешение.
        this.permits = new AtomicInteger(permits);
    }

    public void acquire() throws InterruptedException {
        acquire(1);
    }

    // Если потоку нужны три разрешения, а свободны только два, он подождёт.
    // Пока он ждёт, эти два может взять кто-то ещё.
    public void acquire(int n) throws InterruptedException {
        if (n < 0) throw new IllegalArgumentException("n < 0");
        // Если разрешений хватает, поток сразу идёт дальше.
        // До проверки прерывания дело дойдёт уже в очереди.
        if (tryAcquire(n)) return;

        Thread current = Thread.currentThread();
        waiters.add(current);
        try {
            while (true) {
                // Если поток прервали, interrupted() сбросит флаг,
                // а acquire() бросит исключение.
                if (Thread.interrupted()) throw new InterruptedException();

                // Пока поток вставал в очередь, кто-то мог вернуть разрешение.
                // Перед сном стоит проверить ещё раз.
                if (tryAcquire(n)) return;

                // Если unpark() уже был, поток не уснёт.
                // Бывает и так, что он просыпается сам.
                // Поэтому после park() поток снова проверяет,
                // не прервали ли его и хватает ли разрешений.
                LockSupport.park(this);
            }
        } finally {
            // Ждать больше нечего, поток выходит из очереди.
            // Сюда он попадёт и при прерывании.
            waiters.remove(current);
        }
    }

    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    // Тут поток не ждёт. Нужно три разрешения, а есть два? Тогда сразу получит false.
    public boolean tryAcquire(int n) {
        if (n < 0) throw new IllegalArgumentException("n < 0");

        while (true) {
            int current = permits.get();
            if (current < n) return false;

            // Поток вычитает n, только если в счётчике всё ещё то
            // число, которое он прочитал.
            // Если там уже другое число, пробует снова.
            if (permits.compareAndSet(current, current - n)) {
                return true;
            }
        }
    }

    public void release() {
        release(1);
    }

    public void release(int n) {
        if (n < 0) throw new IllegalArgumentException("n < 0");

        // Даже если два потока вернут разрешения одновременно,
        // в счётчик попадут оба возврата.
        // Если сумма окажется больше Integer.MAX_VALUE, счётчик переполнится.
        permits.addAndGet(n);
        for (Thread waiter : waiters) {
            // Одному потоку нужны три разрешения, другому хватит одного.
            // Поэтому release() будит всех,
            // а дальше каждый сам пробует взять столько, сколько ему нужно.
            LockSupport.unpark(waiter);
        }
    }

    public int availablePermits() {
        // Столько разрешений свободно прямо сейчас.
        // Через миг их уже может забрать другой поток.
        return permits.get();
    }
}
