package quake;
import java.io.*;
import java.net.*;
import java.nio.file.Files;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;

/** Local Windows files inherit the user's directory ACL. No native Unix tools are needed. */
public class WindowsFS extends LocalFileSystem {
    public WindowsFS(){ super(new NativeFiles()); }
    public static class Context extends DelegateToFileSystem {
        public Context(URI uri,Configuration conf) throws IOException, URISyntaxException {
            super(URI.create("file:///"),new NativeFiles(),conf,"file",false);
        }
        @Override public int getUriDefaultPort(){return -1;}
    }
    public static class NativeFiles extends RawLocalFileSystem {
        @Override public void setPermission(Path path, FsPermission perm) throws IOException {
            if(!pathToFile(path).exists()) throw new FileNotFoundException(path.toString());
            // Windows ACLs are inherited from the application data directory.
        }
        @Override public FileStatus getFileLinkStatus(Path path) throws IOException {
            if(Files.isSymbolicLink(pathToFile(path).toPath()))
                throw new IOException("Symbolic links are not supported for local checkpoints");
            return getFileStatus(path);
        }
        @Override public FileStatus[] listStatus(Path path) throws IOException {
            File dir=pathToFile(path);
            if(!dir.isDirectory())return new FileStatus[]{getFileStatus(path)};
            File[] children=dir.listFiles();
            if(children==null)throw new IOException("Cannot list "+dir);
            java.util.List<FileStatus> items=new java.util.ArrayList<>();
            for(File child:children) {
                try {items.add(getFileStatus(new Path(child.toURI())));}
                catch(FileNotFoundException vanished) {}
            }
            return items.toArray(new FileStatus[0]);
        }
    }
}
