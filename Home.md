Welcome to the tg wiki!
<?xml version='1.0' encoding='utf-8'?>
<configuration>
	<property>
		<name>edmhdpif.rules.DIVIDE.params</name>
		<value>N</value>
	</property>
	<property>
		<name>edmhdpif.rules.DIVIDE.code</name>
		<value>result=DATA.toBigInteger().divide(N.toBigInteger())</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateYYYYMMDD.code</name>
		<value>if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(8,'0');
			if(normdata.length()!=8){ result=DATA }
			else{
			result=normdata.substring(0,4)+"-"+normdata.substring(4,6)+"-"+normdata.substring(6,8);}}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateCYYMMDD.code</name>
		<value>
			if(DATA.length()==0) { result=DATA }
			else {
				def	normdata=DATA.padLeft(7,'0');
			if(normdata.length()!=7) { result=DATA }
			else { 
				if (normdata.startsWith("0"))
					normdata="19"+normdata.substring(1)
				else if (normdata.startsWith("1"))
					normdata="20"+normdata.substring(1);
				else if (normdata.startsWith("9"))
-					normdata="99"+normdata.substring(1);
				result=normdata.substring(0,4)+"-"+normdata.substring(4,6)+"-"+normdata.substring(6,8);
			}}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.JulianDateCYYMMDD.code</name>
		<value>
			if(DATA.length()==0) { result=DATA }
			else {
				def	normdata=DATA.padLeft(7,'0');
			if(normdata.length()!=7) { result=DATA }
			else { 
				if (normdata.startsWith("0"))
					normdata="19"+normdata.substring(1)
				else if (normdata.startsWith("1"))
					normdata="20"+normdata.substring(1)
				else if (normdata.startsWith("9"))
					normdata="99"+normdata.substring(1);
				result=normdata.substring(0,4)+"-"+normdata.substring(4,6)+"-"+normdata.substring(6,8);
			}}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateCEMSMMYY.code</name>
		<value>result=DATA.replace("/","")
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateYYYMMDD.code</name>
		<value>
			if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(7,'0');
			if(normdata.length()!=7) { result=DATA }
			else {
			normdata=(normdata.toInteger()+19110000).toString();result=normdata.substring(0,4)+"-"+normdata.substring(4,6)+"-"+normdata.substring(6,8)
			}}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateYYMMDD.code</name>
		<value>
			if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(6,'0');
			if(normdata.length()!=6) { result=DATA }
			else {
			normdata=(normdata.toInteger()+19110000).toString();
			result=normdata.substring(0,4)+"-"+normdata.substring(4,6)+"-"+normdata.substring(6,8)
			}}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.DateYYYMM.code</name>
		<value>
			if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(5,'0');
			if(normdata.length()!=5) { result=DATA}
			else {
			result=(normdata.toInteger()+191100).toString() }
			}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.TimeHHMMSS.code</name>
		<value>if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(6,'0');
			if(normdata.length()!=6) result=DATA
			else
			result=normdata.substring(0,2)+":"+normdata.substring(2,4)+":"+normdata.substring(4,6);
			}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.TimeHHMM.code</name>
		<value>if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(4,'0');
			if(normdata.length()!=4) result=DATA
			else
			result=normdata.substring(0,2)+":"+normdata.substring(2,4);
			}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.Time0HHMMSS.code</name>
		<value>if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(7,'0');
			if(normdata.length()!=7) result=DATA
			else
			result=normdata.substring(1,3)+":"+normdata.substring(3,5)+":"+normdata.substring(5,7)
			}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.TimeHHMMSSMS.code</name>
		<value>if(DATA.length()==0) { result=DATA }
			else {
			def normdata=DATA.padLeft(10,'0');
			if(normdata.length()!=10) result=DATA
			else
			result=normdata.substring(0,2)+":"+normdata.substring(2,4)+":"+normdata.substring(4,6)+"."+normdata.substring(6,8);
			}
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.Replace.params</name>
		<value>src,dst</value>
	</property>
	<property>
		<name>edmhdpif.rules.Replace.code</name>
		<value>
			if (DATA==src) result=dst; else result=DATA;
		</value>
	</property>
	<property>
		<name>edmhdpif.rules.Trim.code</name>
		<value>result=DATA.trim()</value>
	</property>
</configuration>