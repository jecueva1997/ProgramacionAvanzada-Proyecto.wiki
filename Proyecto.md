<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/port.jpg">
  <br><br><b>UNIVERSIDAD TÉCNICA PARTICULAR DE LOJA
  <br><i>LA UNIVERSIDAD CATÓLICA DE LOJA</i>
  <br><br>Programación Avanzada
  <br><br>Ciencias de la Computación
  <br><br><i>Cuarto Ciclo</i>
  <br><br>Proyecto
  <br><br>Integrantes:
  <br><br><i>Jeferson Cueva
  <br>Jordy Esparza</i>
  <br><br>Docente:
  <br><br><i>Ing. Jorge Lopez</i>
  <br><br>Abril/2020 - Agosto/2020
  </b>
</p>


# Big Data
<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/Big-data-830x553.jpg">
  <br>
</p>

## Definición

El Big Data es el análisis masivo de datos. Una cuantía de datos, tan sumamente grande, que las aplicaciones de software de procesamiento de datos que tradicionalmente se venían usando no son capaces de capturar, tratar y poner en valor en un tiempo razonable.[1]

En otras palabras podemos decir que Big Data es un término de carácter evolutivo que describe cualquier cantidad voluminosa de datos los cuales pueden ser estructurados (tienen perfectamente definido la longitud, el formato y el tamaño de sus datos), semiestructurados (no presenta una estructura perfectamente definida, pero si presentan una organización definida en sus metadatos) y no estructurados (no tienen un formato específico) que permiten ser extraídos para obtener la información.

## Funcionalidad del Big Data

Consta de 3 pasos que abren paso a nuevas oportunidades, las cuales son:

1. __Integrar__: tiene la funcionalidad de concretar datos de numerosas fuentes y aplicaciones distintas, para lo cual es necesario incorporar los datos, procesarlos y asegurarse de que estén formateados y disponibles de tal forma que los analistas puedan utilizarlos.

2. __Gestionar__: el Big Data requiere almacenamiento y para lo cual se puede usar la nube y on premises. Sin embargo en la actualidad las personas usan mas la nube por el simple echo de ser compatible con los requisitos tecnológicos actuales y además porque le permite incorporar recursos a medida que los vaya necesitando.

3. __Analizar__: permite realizar un análisis visual de los diversos conjuntos de datos y además seguirlos explorando para realizar nuevos descubrimientos.     

## Las 3 _V_ de Big Data

* __Volumen__: debido a que tiene que tratar con grandes volúmenes de datos no estructurados y de baja densidad como por ejemplo los datos de twitter, en donde para algunas organizaciones podría representar decenas de terabytes de datos.

* __Velocidad__: hace referencia al ritmo en el que recibe los datos y también a la aplicación de alguna acción, en donde la mayor velocidad de los datos se encuentra directamente en la memoria.

* __Variedad__: en este apartado se hace referencia a los distintos tipos de datos que hay disponibles, en la cual Big Data se encarga de transformarlos a datos no estructurados. Pero hay que tener en cuenta que si son datos de texto, audio o video se requerirá un preprocesamiento adicional para lograr obtener un significado y habilitar los metadatos.[2]
 
## Ventajas 

* Mejoran las tomas de decisiones, debido a que cuenta con un gran volumen de datos que ayudan a las organizaciones en la toma  de decisiones.

* Feedback a tiempo real, ya que permite recibir datos a tiempo real y contar con la información necesaria rápidamente.

* Conocimiento del mercado, debido a que permite conocer quienes son los consumidores y así poderse adelantar a sus necesidades.

## Desventajas

* Exceso de datos, debido a que en ocasiones se almacenan y analizan los datos de manera indiscriminada convirtiéndose en un obstáculo que ralentizará las tareas. 

* Ciberseguridad y la política de seguridad de datos.

# Apache Spark
<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/Apache-Spark.jpg">
  <br>
</p>

## Definición
Es un framework de programación que sirve para el procesamiento de datos distribuidos, diseñado para ser rápido y de propósito general, que garantizara una gran flexibilidad e interconexión con otros módulos de Apache. La parte de esencia de spark consta de diferentes APIs y módulos que se ha utilizado en todas la etapas de ciclo de vida del dato, en la que se puede incluir desde el soporte para el análisis interactivo de datos con SQL.[4]

## Funcionamiento de Apache Spark
Es un motor de procesamiento distribuido responsable de distribuir y monitorizar aplicaciones que llegan a constar de múltiples tareas de procesamiento de datos sobre varias maquinas de trabajo, que forman un cluster. Es posible leer los datos desde diferentes soluciones de almacenamiento como Amazon S3 o Google Storage, sistemas de almacenamiento distribuido como HDFS(Sistema de Ficheros Distribuidos de Hadoop), sistemas key-value como Apache Cassandra o buses de mensajes como Kafka(plataforma distribuida de trasmición de datos que permite publicar, almacenar y procesar flujos de registros).

## Características
* Esta integrado con Apache Hadoop.

* Trabaja en memoria, consiguiendo mayor velocidad de procesamiento.

* Nos proporciona API para Java, Scala, Python y R.

* Permite procesamiento en tiempo real de datos.

* Resilient Distributed Dataset (RDD), ya que usa la evaluación perezosa, lo que significa que en todas las transformaciones que vamos realizando sobre los RDD, no se resuelven, si no que se van almacenando en un grafo acíclico dirigido (DAG).[5]

## Componentes
* __Spark Core__: conjunto de librerías donde se apoya el resto de módulos, núcleo del framework.

* __Spark SQL__: es el modulo para el procesamiento de datos estructurados y semiestructurados, que servira para poder transformar y realizar operaciones sobre los dataframes.

* __Spark MLLib__: libreria que contiene numerosos algoritmos de Machine Learning.

* __Spark Graph__: permite el procesamiento e interacción con grafos. 


### Referencias
[1] https://www.masterbigdataucm.com/que-es-big-data/

[2] https://www.oracle.com/es/big-data/what-is-big-data.html

[3] https://www.master-bigdata.com/ventajas-y-desventajas-big-data/

[4] https://www.icemd.com/digital-knowledge/articulos/apache-spark-introduccion-que-es-y-como-funciona/

[5] https://openwebinars.net/blog/que-es-apache-spark/