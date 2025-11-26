package subasta.servidor;

import subasta.comun.MiSocketStream;
import java.util.*;

public class EstadoSubasta {
    private double precioActual;
    private String ganadorActual;
    private boolean subastaAbierta;
    
    // Lista de clientes conectados a ESTE nodo (si es líder)
    private List<MiSocketStream> clientesConectados = new ArrayList<>();
    
    private Timer temporizador;
    private final int DURACION_SUBASTA = 60000; // 1 min

    public EstadoSubasta(double precioInicial) {
        this.precioActual = precioInicial;
        this.ganadorActual = "Nadie";
        this.subastaAbierta = true;
        iniciarTemporizador(DURACION_SUBASTA);
    }

    private void iniciarTemporizador(int milisegundos) {
        temporizador = new Timer();

        // AVISO DE 10 SEGUNDOS
        temporizador.schedule(new TimerTask() {
            @Override
            public void run() {
                if (subastaAbierta) {
                    String alerta = "\n***********************************************\n" +
                                    "!!! ATENCIÓN: Quedan 10 segundos para cerrar !!!\n" +
                                    "!!! OFERTA AHORA O PIERDE LA OPORTUNIDAD !!!\n" +
                                    "***********************************************";
                    broadcast(alerta);
                }
            }
        }, Math.max(0, milisegundos - 10000));

        // CIERRE DE SUBASTA
        temporizador.schedule(new TimerTask() {
            @Override
            public void run() {
                cerrarSubasta();
            }
        }, milisegundos);
    }

    private synchronized void cerrarSubasta() {
        if (!subastaAbierta) return;
        subastaAbierta = false;
        temporizador.cancel();

        String mensajeFinal = "\n=============================================\n" +
                              "           SUBASTA FINALIZADA \n" +
                              "=============================================\n" +
                              " GANADOR: " + ganadorActual.toUpperCase() + "\n" +
                              " PRECIO FINAL: $" + precioActual + "\n" +
                              "=============================================";
        broadcast(mensajeFinal);
    }

    // --- MÉTODOS DE LÓGICA DE NEGOCIO ---

    public synchronized void agregarCliente(MiSocketStream cliente) {
        clientesConectados.add(cliente);
    }

    public synchronized void eliminarCliente(MiSocketStream cliente) {
        clientesConectados.remove(cliente);
    }

    // Procesa una oferta localmente
    public synchronized String procesarOferta(double monto, String usuario) {
        if (!subastaAbierta) {
            return "ERROR: La subasta ha finalizado.";
        }
        if (monto > precioActual) {
            precioActual = monto;
            ganadorActual = usuario;
            broadcast(">> NUEVA OFERTA: " + usuario + " sube la apuesta a $" + monto);
            return "OK: Tu oferta de $" + monto + " es la más alta.";
        } else {
            return "ERROR: Oferta rechazada. Debes superar $" + precioActual;
        }
    }

    // --- MÉTODOS DE REPLICACIÓN (DISTRIBUIDOS) ---
    
    // Este método se llama cuando recibimos un SYNC de otro nodo Líder
    public synchronized void forzarSincronizacion(double precio, String ganador, boolean estadoAbierto) {
        this.precioActual = precio;
        this.ganadorActual = ganador;
        // Solo actualizamos el estado si cambia, para no reiniciar timers innecesariamente
        if (this.subastaAbierta != estadoAbierto) {
            this.subastaAbierta = estadoAbierto;
            if (!subastaAbierta && temporizador != null) temporizador.cancel();
        }
        System.out.println("--- [REPLICACIÓN] Datos actualizados: $" + precio + " (" + ganador + ") ---");
    }

    public synchronized String getEstadoString() {
        if (subastaAbierta)
            return "ITEM: Laptop Gamer | PRECIO ACTUAL: $" + precioActual + " | LIDER: " + ganadorActual;
        else
            return "SUBASTA CERRADA. Ganador: " + ganadorActual;
    }

    public boolean isSubastaAbierta() { return subastaAbierta; }

    private void broadcast(String mensaje) {
        List<MiSocketStream> copia;
        synchronized(this) { copia = new ArrayList<>(clientesConectados); }
        for (MiSocketStream c : copia) {
            try { c.enviaMensaje(mensaje); } catch (Exception e) {}
        }
    }
}