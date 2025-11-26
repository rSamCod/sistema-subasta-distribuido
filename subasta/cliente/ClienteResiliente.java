package subasta.cliente;

import subasta.comun.MiSocketStream;
import java.io.IOException;
import java.util.Scanner;

public class ClienteResiliente {
    private static final int[] PUERTOS_SERVIDORES = {7004, 7003, 7002, 7001};
    
    // VARIABLES CRÍTICAS VOLÁTILES (Para que todos los hilos vean los cambios al instante)
    private static volatile MiSocketStream socket; 
    private static volatile boolean reconectando = false; 
    
    private static String nombreUsuario;
    private static final String PROMPT = ">> $";
    
    // Objeto monitor para sincronizar la reconexión
    private static final Object lockReconexion = new Object();

    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);
        
        System.out.println("--- SUBASTA ALTA DISPONIBILIDAD ---");
        System.out.print("Ingresa tu nombre: ");
        nombreUsuario = scanner.nextLine();
        
        System.out.println("Conectando al cluster...");
        forzarReconexion(); // Primera conexión
        
        System.out.println("\n[SISTEMA CONECTADO] Ya puedes ofertar.");
        System.out.print(PROMPT);

        // -----------------------------------------------------------------
        // HILO 1: ESCUCHA (Listener)
        // -----------------------------------------------------------------
        Thread listenerThread = new Thread(() -> {
            while (true) {
                try {
                    // Si estamos reconectando, esperamos pacientemente
                    if (reconectando || socket == null) {
                        Thread.sleep(200);
                        continue;
                    }

                    String mensaje = socket.recibeMensaje();
                    
                    if (mensaje == null) throw new IOException("Server Connection Reset");
                    
                    // Limpieza visual de consola
                    System.out.print("\r                                                   \r");
                    System.out.println(mensaje);
                    System.out.print(PROMPT);

                } catch (Exception e) {
                    // Si falla la lectura, gatillamos la reconexión global
                    if (!reconectando) {
                        gestionarFallo();
                    }
                }
            }
        });
        listenerThread.start();

        // -----------------------------------------------------------------
        // HILO 2: ESCRITURA (Main Thread)
        // -----------------------------------------------------------------
        while (true) {
            String input = scanner.nextLine();
            if (!input.trim().isEmpty()) {
                // Enviamos la oferta. Si falla, este método se encarga de reintentar
                enviarOfertaResiliente("OFERTAR " + input);
            }
            // Siempre repintamos el prompt para que se vea "vivo"
            System.out.print(PROMPT);
        }
    }

    /**
     * Intenta enviar el mensaje. Si hay fallo de red, se BLOQUEA
     * esperando a que vuelva la conexión y luego lo envía.
     * El usuario NO PIERDE su oferta.
     */
    private static void enviarOfertaResiliente(String mensaje) {
        boolean enviado = false;
        
        while (!enviado) {
            if (reconectando || socket == null) {
                // Si estamos en mantenimiento, esperamos un poco y volvemos a chequear
                try { Thread.sleep(100); } catch (Exception e) {}
                continue;
            }

            try {
                socket.enviaMensaje(mensaje);
                enviado = true; // ¡Éxito!
            } catch (Exception e) {
                // Si falla el envío, declaramos emergencia
                gestionarFallo();
                // Y el bucle while volverá a intentar enviar el mensaje en la siguiente vuelta
            }
        }
    }

    /**
     * Método centralizado para manejar fallos.
     * Usa un lock para que solo UN hilo inicie la reconexión.
     */
    private static void gestionarFallo() {
        synchronized (lockReconexion) {
            if (reconectando) return; // Ya alguien más lo está arreglando
            reconectando = true;
            socket = null; // Matamos la referencia anterior
        }

        // Ejecutamos la búsqueda en un hilo aparte o aquí mismo (aquí mismo es más seguro para bloquear)
        forzarReconexion();
        
        // Una vez recuperado:
        synchronized (lockReconexion) {
            reconectando = false;
        }
    }

    /**
     * Bucle infinito que no para hasta encontrar un servidor vivo.
     */
    private static void forzarReconexion() {
        while (true) {
            for (int puerto : PUERTOS_SERVIDORES) {
                try {
                    MiSocketStream tempSocket = new MiSocketStream("localhost", puerto);
                    
                    // PROTOCOLO DE RECUPERACIÓN (Handshake)
                    tempSocket.recibeMensaje(); // "Bienvenido..."
                    tempSocket.enviaMensaje(nombreUsuario); // Re-autenticamos
                    tempSocket.recibeMensaje(); // Estado actual
                    
                    // Si llegamos aquí, la conexión es SÓLIDA.
                    socket = tempSocket;
                    return; // Salimos del bucle
                    
                } catch (IOException e) {
                    // Este puerto falló, probamos el siguiente...
                }
            }
            // Si barrimos todos los puertos y nada, esperamos 500ms antes de volver a barrer
            try { Thread.sleep(500); } catch (InterruptedException e) {}
        }
    }
}