import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class CsvReader {

    // Mapper: передаємо CsvItem і як ключ, і як значення!
    public static class CsvMapper extends Mapper<LongWritable, Text, CsvItem, CsvItem> {
        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("id,fake_sid") || line.trim().isEmpty()) {
                return;
            }

            CsvItem item = new CsvItem(line);
            if (item.getRegId() != null) {
                context.write(item, item);
            }
        }
    }

    public static class CsvReducer extends Reducer<CsvItem, CsvItem, CsvItem, NullWritable> {
        @Override
        public void reduce(CsvItem key, Iterable<CsvItem> values, Context context)
                throws IOException, InterruptedException {

            for (CsvItem value : values) {
                context.write(value, NullWritable.get());
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args == null || args.length < 2) {
            printHelp();
            System.exit(1);
        } else {
            doJob(args[0], args[1]);
        }
    }

    public static void printHelp() {
        System.out.println("hadoop jar lab3-1.0-SNAPSHOT.jar <input_path> <output_path>");
    }

    public static void doJob(String inputPath, String outputPath) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "SortCsvItems");

        job.setJarByClass(CsvReader.class);
        job.setMapperClass(CsvMapper.class);
        job.setReducerClass(CsvReducer.class);

        job.setMapOutputKeyClass(CsvItem.class);
        job.setMapOutputValueClass(CsvItem.class);

        job.setOutputKeyClass(CsvItem.class);
        job.setOutputValueClass(NullWritable.class);

        FileInputFormat.addInputPath(job, new Path(inputPath));
        if (outputPath != null && !outputPath.isEmpty()) {
            FileOutputFormat.setOutputPath(job, new Path(outputPath));
        }

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}