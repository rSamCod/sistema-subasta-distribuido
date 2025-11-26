package subasta.servidor;

import subasta.comun.MiSocketStream;
import java.io.IOException;

public class HiloClienteCluster implements Runnable {
    private MiSocketStream socket;
    private EstadoSubasta subasta;
    private ServidorCluster nodoServidor; // Referencia para poder replicar
    private String nombreUsuario;

    public HiloClienteCluster(MiSocketStream s, EstadoSubasta sub, ServidorCluster nodo) {
        this.socket = s;
        this.subasta = sub;
        this.nodoServidor = nodo;
    }

    @Override
    public void run() {
        try {
            // Protocolo de inicio
            socket.enviaMensaje("Bienvenido al Nodo " + nodoServidor.getMiId() + ". Ingresa tu nombre:");
            this.nombreUsuario = socket.recibeMensaje();
            
            subasta.agregarCliente(socket);
            socket.enviaMensaje(subasta.getEstadoString());

            while (true) {
                String mensaje = socket.recibeMensaje();
                if (mensaje == null || mensaje.equals(".")) break;

                if (mensaje.startsWith("OFERTAR")) {
                    try {
                        double monto = Double.parseDouble(mensaje.split(" ")[1]);
                        String respuesta = subasta.procesarOferta(monto, nombreUsuario);
                        socket.enviaMensaje(respuesta);
                        
                        // SI LA OFERTA FUE UN ÉXITO, REPLICAMOS A LOS OTROS NODOS
                        if (respuesta.startsWith("OK")) {
                            nodoServidor.replicarNuevaOferta(monto, nombreUsuario);
                        }
                    } catch (Exception e) {
                        socket.enviaMensaje("ERROR: Formato incorrecto.");
                    }
                }
            }
        } catch (IOException e) {
            // Cliente desconectado
        } finally {
            subasta.eliminarCliente(socket);
            try { socket.close(); } catch (Exception e) {}
        }
    }
}