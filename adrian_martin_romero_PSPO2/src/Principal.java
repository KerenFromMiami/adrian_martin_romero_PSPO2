import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;

public class Principal {
    public static void main(String[] args) throws Exception {
        // Una copia para empezar siempre la prueba con los mismos datos.
        Path inicial = Paths.get("paises_iniciales.txt");
        Path fichero = Paths.get("paises_prueba.txt");
        Files.copy(inicial, fichero, StandardCopyOption.REPLACE_EXISTING);
        ArchivoPaises archivo = new ArchivoPaises(fichero);
        Semaphore lectorPreparado = new Semaphore(0);

        Thread lector1 = new Thread(new Lector(archivo, "Austria", null), "Lector 1");
        Thread lector2 = new Thread(new Lector(archivo, "Francia", null), "Lector 2");
        Thread lector3 = new Thread(new Lector(archivo, "Italia", null), "Lector 3");
        Thread lector4 = new Thread(new Lector(archivo, "Espana", lectorPreparado), "Lector 4");
        lector1.start();
        lector2.start();
        lector3.start();
        lector4.start();

        // Esperamos a que el lector de Espana haya buscado antes de escribir.
        lectorPreparado.acquire();
        Thread escritor1 = new Thread(new Escritor(archivo, "Espana", "Madrid"), "Escritor 1");
        Thread escritor2 = new Thread(new Escritor(archivo, "Canada", "Ottawa"), "Escritor 2");
        Thread escritor3 = new Thread(new Escritor(archivo, "Francia", "Paris"), "Escritor 3");
        escritor1.start();
        escritor2.start();
        escritor3.start();

        lector1.join();
        lector2.join();
        lector3.join();
        lector4.join();
        escritor1.join();
        escritor2.join();
        escritor3.join();
        System.out.println("Fin de la prueba. Resultado en paises_prueba.txt");
    }
}

class ArchivoPaises {
    private final Path fichero;
    private final Semaphore maxLectores = new Semaphore(4, true);
    private final Semaphore mutexLectores = new Semaphore(1, true);
    private final Semaphore accesoFichero = new Semaphore(1, true);
    private final Semaphore mutexEspera = new Semaphore(1, true);
    private final List<Semaphore> esperando = new ArrayList<>();
    private int lectores = 0;

    ArchivoPaises(Path fichero) {
        this.fichero = fichero;
    }

    private void entrarLectura() throws InterruptedException {
        maxLectores.acquire();
        boolean mutexCogido = false;
        boolean entradaCompletada = false;
        try {
            mutexLectores.acquire();
            mutexCogido = true;
            // El primer lector cierra el paso a los escritores.
            if (lectores == 0) {
                accesoFichero.acquire();
            }
            lectores++;
            entradaCompletada = true;
        } finally {
            if (mutexCogido) mutexLectores.release();
            if (!entradaCompletada) maxLectores.release();
        }
    }

    private void salirLectura() {
        mutexLectores.acquireUninterruptibly();
        try {
            lectores--;
            // El último lector deja libre el fichero.
            if (lectores == 0) accesoFichero.release();
        } finally {
            mutexLectores.release();
            maxLectores.release();
        }
    }

    // Búsqueda línea a línea. Se llama siempre con acceso al fichero.
    private String buscar(String pais) throws IOException {
        try (BufferedReader lector = Files.newBufferedReader(fichero, StandardCharsets.UTF_8)) {
            String linea;
            while ((linea = lector.readLine()) != null) {
                String[] datos = linea.split(":", 2);
                if (datos.length == 2 && datos[0].trim().equalsIgnoreCase(pais)) {
                    return datos[1].trim();
                }
            }
        }
        return null;
    }

    public void consultar(String pais, Semaphore aviso) throws IOException, InterruptedException {
        boolean avisado = false;
        try {
            while (true) {
                Semaphore miEspera = null;
                String capital;
                entrarLectura();
                try {
                    capital = buscar(pais);
                    if (capital == null) {
                        miEspera = new Semaphore(0);
                        // Nos apuntamos antes de soltar la lectura para no perder el aviso.
                        mutexEspera.acquireUninterruptibly();
                        try {
                            esperando.add(miEspera);
                        } finally {
                            mutexEspera.release();
                        }
                        System.out.println(Thread.currentThread().getName() + ": " + pais + " no existe, espero.");
                        if (aviso != null && !avisado) {
                            aviso.release();
                            avisado = true;
                        }
                    }
                } finally {
                    salirLectura();
                }

                if (capital != null) {
                    System.out.println(Thread.currentThread().getName() + ": la capital de " + pais + " es " + capital);
                    return;
                }

                try {
                    miEspera.acquire();
                } catch (InterruptedException e) {
                    mutexEspera.acquireUninterruptibly();
                    try {
                        esperando.remove(miEspera);
                    } finally {
                        mutexEspera.release();
                    }
                    throw e;
                }
                // Si se ha añadido otro país, buscamos y esperamos otra vez si hace falta.
            }
        } finally {
            // También desbloqueamos el main si ha ocurrido un error en el lector.
            if (aviso != null && !avisado) aviso.release();
        }
    }

    public void escribir(String pais, String capital) throws IOException, InterruptedException {
        accesoFichero.acquire();
        try {
            if (buscar(pais) != null) {
                System.out.println(Thread.currentThread().getName() + ": " + pais + " ya existe, no lo añado.");
                return;
            }
            String linea = pais + ":" + capital + System.lineSeparator();
            Files.write(fichero, linea.getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
            System.out.println(Thread.currentThread().getName() + ": añadido " + pais + ":" + capital);

            // Avisamos a todos los lectores que esperan un cambio en el fichero.
            mutexEspera.acquireUninterruptibly();
            try {
                for (Semaphore espera : esperando) espera.release();
                esperando.clear();
            } finally {
                mutexEspera.release();
            }
        } finally {
            accesoFichero.release();
        }
    }
}

class Lector implements Runnable {
    private final ArchivoPaises archivo;
    private final String pais;
    private final Semaphore aviso;

    Lector(ArchivoPaises archivo, String pais, Semaphore aviso) {
        this.archivo = archivo;
        this.pais = pais;
        this.aviso = aviso;
    }

    @Override
    public void run() {
        try {
            archivo.consultar(pais, aviso);
        } catch (IOException e) {
            System.err.println("Error leyendo el fichero: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println(Thread.currentThread().getName() + " interrumpido.");
        }
    }
}

class Escritor implements Runnable {
    private final ArchivoPaises archivo;
    private final String pais;
    private final String capital;

    Escritor(ArchivoPaises archivo, String pais, String capital) {
        this.archivo = archivo;
        this.pais = pais;
        this.capital = capital;
    }

    @Override
    public void run() {
        try {
            archivo.escribir(pais, capital);
        } catch (IOException e) {
            System.err.println("Error escribiendo en el fichero: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println(Thread.currentThread().getName() + " interrumpido.");
        }
    }
}
