package name;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class JobName {

	/** time stamp formatting */
	public static final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyMMddHHmm");

	/** stage counter */
	public static int stage = 0;

	/** start of first job */
	public static LocalDateTime firstjob = null;

	public static final String getStamp() {
		if (firstjob==null) firstjob = LocalDateTime.now();
		return firstjob.format(formatter);
	}

	public static final String getJobName(String exercisename) {
		return String.format("%s-%s-%d", exercisename.toUpperCase(), getStamp(), stage++);
	}

	public static void main(String[] args) {
		System.out.println(getJobName("test"));
		System.out.println(getJobName("Test"));
	}

}
