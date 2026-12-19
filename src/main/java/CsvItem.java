import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Objects;
import java.util.UUID;
import org.apache.hadoop.io.WritableComparable;

public class CsvItem implements WritableComparable<CsvItem> {

    private UUID id;
    private int sid;
    private Date adt;
    private short aeid;
    private UUID msgid;
    private Byte regid;

    public static final DateFormat FORMATTER = new SimpleDateFormat("yyyy-MM-dd HH:mm:ssZ");
    public static final String[] SEPARATORS = new String[] { ",", ";", "\t", "|" };

    public CsvItem() {
        this("");
    }

    public CsvItem(String s) {
        fromString(s == null ? "" : s, ",");
    }

    public static String convertFromHex(String s) {
        if (s == null || s.isEmpty()) return "";
        int len = s.length() >>> 1;
        byte[] array = new byte[len];
        for (int i = 0; i < len; ++i) {
            int high = Character.digit(s.charAt(i << 1), 16);
            int low = Character.digit(s.charAt((i << 1) + 1), 16);
            array[i] = (byte) ((high << 4) | low);
        }
        return new String(array);
    }

    public static String convertToHex(String s) {
        if (s == null) return "";
        int len = s.length();
        char[] array = new char[len << 1];
        for (int i = 0; i < len; ++i) {
            int v = s.charAt(i);
            array[i << 1] = Character.forDigit((v >> 4) & 0xf, 16);
            array[(i << 1) + 1] = Character.forDigit(v & 0xf, 16);
        }
        return new String(array);
    }

    private void fromString(String s, String splitter) {
        if (s == null || s.trim().isEmpty()) return;
        if (s.startsWith("id,fake_sid")) return;

        String[] ss = s.split(splitter);
        int len = ss.length;

        try {
            this.id = (len > 0 && !ss[0].isEmpty()) ? UUID.fromString(convertFromHex(ss[0])) : UUID.randomUUID();

            if (len > 1 && ss[1].length() >= 10 && ss[1].substring(0, 3).equalsIgnoreCase("SID")) {
                this.sid = Integer.parseInt(ss[1].substring(3, 10));
            }

            this.adt = FORMATTER.parse((len > 2 && !ss[2].isEmpty()) ? ss[2] : "2013-01-01 00:00:00+0400");
            if (len > 3 && !ss[3].isEmpty()) this.aeid = Short.parseShort(ss[3]);
            this.msgid = (len > 4 && !ss[4].isEmpty()) ? UUID.fromString(ss[4]) : UUID.randomUUID();
            this.regid = (len > 5 && !ss[5].trim().isEmpty()) ? Byte.parseByte(ss[5].trim()) : null;
        } catch (ParseException | IllegalArgumentException ex) {
            // Ігноруємо помилки парсингу
        }
    }

    public Byte getRegId() {
        return regid;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(this.toString());
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        String s = in.readUTF();
        if (s == null || s.isEmpty()) return;
        for (String sep : SEPARATORS) {
            if (s.contains(sep)) {
                fromString(s, sep);
                break;
            }
        }
    }

    @Override
    public int compareTo(CsvItem o) {
        if (o == null) return 1;
        if (this == o) return 0;

        // 1. Сортування за regid
        if (!Objects.equals(this.regid, o.regid)) {
            if (this.regid == null) return -1;
            if (o.regid == null) return 1;
            return Byte.compare(this.regid, o.regid);
        }

        // 2. Сортування за fake_sid (sid)
        if (this.sid != o.sid) {
            return Integer.compare(this.sid, o.sid);
        }

        // 3. Сортування за adt (Date)
        if (!Objects.equals(this.adt, o.adt)) {
            if (this.adt == null) return -1;
            if (o.adt == null) return 1;
            return this.adt.compareTo(o.adt);
        }

        if (this.id != null && o.id != null) {
            int val = this.id.compareTo(o.id);
            if (val != 0) return val;
        }
        return 0;
    }

    @Override
    public String toString() {
        if (id == null || adt == null || msgid == null) return "";
        return String.format("%s,SID%07d,%s,%04d,%s,%d",
                convertToHex(id.toString()),
                sid,
                FORMATTER.format(adt),
                aeid,
                msgid.toString(),
                regid);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        return compareTo((CsvItem) obj) == 0;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, sid, adt, aeid, msgid, regid);
    }
}