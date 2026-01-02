package com.java.cl;

import java.util.*;
import java.util.concurrent.*;

import static java.util.stream.Collectors.joining;

class Result {

    private static int CHUNK_SIZE = 100;

    static class RangeProcessorTask implements Callable<Long> {

        private final Long start;
        private final Long end;

        public RangeProcessorTask(Long start, Long end) {
            this.start = start;
            this.end = end;
        }

        @Override
        public  Long call() {
            Long sum = 0L;

            for (Long i = start; i < end; i++) {
                if (i < 0) {
                    throw new NegativeNumberException(i);
                }
                if ((i & 1) == 0) {
                    sum += i;
                }
            }
            return sum;
        }
    }

    static class NegativeNumberException extends RuntimeException {
        private final Long number;

        public NegativeNumberException(Long number) {
            this.number = number;
        }

        public Long getNumber() {
            return number;
        }
    }

    public static List<Integer> processNumbersConcurrently(Long rangoA, Long rangoB) {

        final long MAX_RANGE = 5_000_000L;

        long rangeSize = rangoB - rangoA;
        if (rangeSize > MAX_RANGE) {
            return List.of(-9999);
        }

        ExecutorService executor = Executors.newFixedThreadPool(10);

        List<Long> negativos = new ArrayList<>();
        List<Future<Long>> futures = new ArrayList<>();

        Long sumaTotalPares = 0L;

        for (Long i = rangoA; i < rangoB; i += CHUNK_SIZE) {

            Long start =  i;
            Long end =  Math.min(i + CHUNK_SIZE , rangoB);

            futures.add(executor.submit(
                    new RangeProcessorTask(start, end)
            ));
        }


        for (Future<Long> future : futures) {
            try {
                sumaTotalPares += future.get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof NegativeNumberException ex) {
                    negativos.add(ex.getNumber());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        executor.shutdown();

        List<Integer> resultado = new ArrayList<>();

        for (Long n : negativos) {
            resultado.add(Math.toIntExact(n));
        }

        resultado.add(Math.toIntExact(sumaTotalPares));
        return resultado;
    }

}


 class NegativeNumberException extends RuntimeException {
    private final Long number;

    public NegativeNumberException(Long number) {
        super("Número negativo encontrado: " + number);
        this.number = number;
    }

    public Long getNumber() {
        return number;
    }
}

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    public static void main(String[] args) {

        long rangoA = -1000L;
        long rangoB = 1001L;
        List<Integer> result = Result.processNumbersConcurrently(rangoA, rangoB);
        System.out.println(result.stream() .map(Object::toString) .collect(joining("\n")) + "\n" );

    }
}