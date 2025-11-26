package subasta.servidor;

import subasta.comun.MiSocketStream;
import java.io.*;
import java.net.*;
import java.util.*;

public class ServidorCluster {

    private static final Map<Integer, Integer> PUERTOS_BULLY = new HashMap<>();
    private static final Map<Integer, Integer> PUERTOS_SERVICIO = new HashMap<>();
    
    static {
        PUERTOS_BULLY.put(1, 5001); PUERTOS_SERVICIO.put(1, 7001);
        PUERTOS_BULLY.put(2, 5002); PUERTOS_SERVICIO.put(2, 7002);
        PUERTOS_BULLY.put(3, 5003); PUERTOS_SERVICIO.put(3, 7003);
        PUERTOS_BULLY.put(4, 5004); PUERTOS_SERVICIO.put(4, 7004);
    }

    private int miId;
    private int puertoInterno;
    private int puertoServicio;
    
    // Variables de Estado
    private int coordinadorActual = -1;
    private EstadoSubasta subasta;
    private ServerSocket serverSocketClientes;
    private boolean soyLiderServicio = false;

    public ServidorCluster(int id) {
        this.miId = id;
        this.puertoInterno = PUERTOS_BULLY.get(id);
        this.puertoServicio = PUERTOS_SERVICIO.get(id);
        this.subasta = new EstadoSubasta(100.0);
    }

    public int getMiId() { return miId; }

    public void iniciar() {
        System.out.println(">>> NODO " + miId + " INICIADO. [Monitor: " + puertoInterno + "]");
        
        // 1. Escuchar mensajes internos (Bully)
        new Thread(this::escucharMensajesInternos).start();

        // 2. MONITOR CARDÍACO (HEARTBEAT) - Este es el que detecta el Ctrl+C
        new Thread(this::monitorizarLider).start();

        // 3. Info de consola
        new Thread(this::consolaInformativa).start();

        // Al arrancar, buscamos quién manda
        iniciarProcesoEleccion();
    }

    // --- CORAZÓN DEL SISTEMA: DETECCIÓN DE FALLOS REALES ---
    private void monitorizarLider() {
        while (true) {
            try {
                // Chequeo cada 1.5 segundos. Si el líder muere, quiero saberlo rápido.
                Thread.sleep(1500); 
                
                // Si NO soy el líder, y sé quién es el líder, lo vigilo.
                if (coordinadorActual != -1 && coordinadorActual != miId) {
                    if (!pingNodo(coordinadorActual)) {
                        System.out.println("\n!!! ALERTA CRÍTICA: El Líder " + coordinadorActual + " ha desaparecido (Posible Ctrl+C). !!!");
                        System.out.println("!!! Iniciando Protocolo de Emergencia !!!\n");
                        
                        // Asumimos que murió y convocamos elecciones
                        iniciarProcesoEleccion();
                    }
                }
            } catch (InterruptedException e) {}
        }
    }

    // Intenta abrir un socket real. Si el proceso murió, el S.O. rechaza la conexión.
    private boolean pingNodo(int idNodo) {
        int puertoDestino = PUERTOS_BULLY.get(idNodo);
        try (Socket s = new Socket()) {
            // Timeout de conexión: Si no conecta en 500ms, asumimos muerte o lag extremo
            s.connect(new InetSocketAddress("localhost", puertoDestino), 500);
            
            s.setSoTimeout(500); // Timeout de lectura
            PrintWriter out = new PrintWriter(s.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            
            out.println("PING");
            String respuesta = in.readLine(); // Si retorna null o falla, es muerte
            return "PONG".equals(respuesta);
            
        } catch (IOException e) {
            // ConnectException = El proceso no existe (Ctrl+C)
            // SocketTimeoutException = El proceso está colgado
            return false; 
        }
    }

    // --- LÓGICA BULLY / INTERNA ---
    private void escucharMensajesInternos() {
        try (ServerSocket server = new ServerSocket(puertoInterno)) {
            while (true) {
                // El accept() bloquea hasta que llega algo. 
                // Si este proceso muere (Ctrl+C), el S.O. cierra este puerto automáticamente.
                Socket s = server.accept();
                new Thread(() -> procesarMensajeInterno(s)).start();
            }
        } catch (IOException e) { e.printStackTrace(); }
    }

    private void procesarMensajeInterno(Socket socket) {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {
            
            String mensaje = in.readLine();
            if (mensaje == null) return;
            String[] partes = mensaje.split(":");
            String tipo = partes[0];

            switch (tipo) {
                case "PING":
                    out.println("PONG");
                    break;
                case "ELECTION":
                    int idRemitente = Integer.parseInt(partes[1]);
                    if (miId > idRemitente) {
                        out.println("OK");
                        iniciarProcesoEleccion();
                    }
                    break;
                case "COORDINATOR":
                    int idNuevoLider = Integer.parseInt(partes[1]);
                    coordinadorActual = idNuevoLider;
                    System.out.println(">>> Consenso alcanzado: El nuevo Líder es NODO " + idNuevoLider);
                    // Si yo creía que era líder y alguien con ID mayor me ganó, renuncio
                    if (soyLiderServicio && idNuevoLider != miId) detenerServicioClientes();
                    break;
                case "SYNC":
                    // Replicación pasiva
                    subasta.forzarSincronizacion(Double.parseDouble(partes[1]), partes[2], partes[3].equals("1"));
                    break;
            }
        } catch (Exception e) {}
    }

    // --- ELECCIONES ---
    private void iniciarProcesoEleccion() {
        boolean alguienRespondio = false;
        for (Map.Entry<Integer, Integer> nodo : PUERTOS_BULLY.entrySet()) {
            if (nodo.getKey() > miId) {
                if (enviarMensajeEleccion(nodo.getValue())) alguienRespondio = true;
            }
        }
        if (!alguienRespondio) proclamarCoordinador();
    }

    private boolean enviarMensajeEleccion(int puerto) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("localhost", puerto), 300); // Fast fail
            PrintWriter out = new PrintWriter(s.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            out.println("ELECTION:" + miId);
            return "OK".equals(in.readLine());
        } catch (IOException e) { return false; }
    }

    private void proclamarCoordinador() {
        this.coordinadorActual = miId;
        System.out.println("\n!!! NO HAY NODOS SUPERIORES ACTIVOS !!!");
        System.out.println("!!! ASUMO EL LIDERAZGO DEL CLUSTER !!!\n");
        
        // Avisar a todos (Broadcast interno)
        for (Integer puerto : PUERTOS_BULLY.values()) {
            if (puerto != puertoInterno) enviarMensajeInterno(puerto, "COORDINATOR:" + miId);
        }
        iniciarServicioClientes();
    }

    private void enviarMensajeInterno(int puerto, String msg) {
        try (Socket s = new Socket("localhost", puerto);
             PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {
            out.println(msg);
        } catch (IOException e) { /* Ignorar nodos muertos */ }
    }

    // --- SERVICIO CLIENTES ---
    private void iniciarServicioClientes() {
        if (soyLiderServicio) return;
        soyLiderServicio = true;
        new Thread(() -> {
            try {
                serverSocketClientes = new ServerSocket(puertoServicio);
                System.out.println("$$$ PUERTO " + puertoServicio + " ABIERTO PARA SUBASTAS $$$");
                while (soyLiderServicio) {
                    Socket s = serverSocketClientes.accept();
                    MiSocketStream ms = new MiSocketStream(s);
                    new Thread(new HiloClienteCluster(ms, subasta, this)).start();
                }
            } catch (IOException e) { /* Cierre normal al dejar de ser líder */ }
        }).start();
    }

    private void detenerServicioClientes() {
        soyLiderServicio = false;
        try {
            if (serverSocketClientes != null) serverSocketClientes.close();
        } catch (IOException e) {}
        System.out.println("$$$ Dejando de servir clientes (Ya no soy líder) $$$");
    }
    
    // Método para replicar (llamado desde HiloCliente)
    public void replicarNuevaOferta(double monto, String usuario) {
        String msg = "SYNC:" + monto + ":" + usuario + ":" + (subasta.isSubastaAbierta() ? "1" : "0");
        for (Integer id : PUERTOS_BULLY.keySet()) {
            if (id != miId) enviarMensajeInterno(PUERTOS_BULLY.get(id), msg);
        }
    }

    // --- INTERFAZ SOLO INFORMATIVA ---
    private void consolaInformativa() {
        Scanner scanner = new Scanner(System.in);
        while (scanner.hasNextLine()) {
            String cmd = scanner.nextLine();
            if (cmd.equalsIgnoreCase("info")) {
                System.out.println("[ESTADO] " + subasta.getEstadoString());
                System.out.println("[ROL] " + (soyLiderServicio ? "LIDER" : "BACKUP (Observando a Nodo " + coordinadorActual + ")"));
            }
        }
    }

    public static void main(String[] args) {
        if (args.length != 1) return;
        new ServidorCluster(Integer.parseInt(args[0])).iniciar();
    }
}