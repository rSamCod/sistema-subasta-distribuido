package subasta.comun;

import java.net.*;
import java.io.*;

public class MiSocketStream {
    private Socket socket;
    private BufferedReader entrada;
    private PrintWriter salida;

    // Constructor para conectar a un servidor (Cliente)
    public MiSocketStream(String maquina, int puerto) throws IOException {
        this.socket = new Socket(maquina, puerto);
        establecerFlujos();
    }

    // Constructor para aceptar un cliente (Servidor)
    public MiSocketStream(Socket socket) throws IOException {
        this.socket = socket;
        establecerFlujos();
    }

    private void establecerFlujos() throws IOException {
        InputStream is = socket.getInputStream();
        entrada = new BufferedReader(new InputStreamReader(is));
        OutputStream os = socket.getOutputStream();
        salida = new PrintWriter(new OutputStreamWriter(os), true); // Auto-flush activado
    }

    public void enviaMensaje(String mensaje) {
        if (socket.isClosed()) return;
        salida.println(mensaje);
    }

    public String recibeMensaje() throws IOException {
        return entrada.readLine();
    }

    public void close() throws IOException {
        socket.close();
    }

    public boolean isClosed() {
        return socket.isClosed();
    }
}