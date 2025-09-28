/*
	Original author of the starter code
    Tanzir Ahmed
    Department of Computer Science & Engineering
    Texas A&M University
    Date: 2/8/20
	
	Please include your Name, UIN, and the date below
	Name: Nikhil Joy
	UIN: 234002428
	Date: 09/22/25
*/
#include "common.h"
#include "FIFORequestChannel.h"
#include <cstring>
#include <cstdio>
#include <algorithm>
#include <unistd.h>
#include <sys/wait.h>
#include <vector>
#include <fstream>
#include <iomanip> 


using namespace std;


int main (int argc, char *argv[]) {
	int opt;
	int p = -1; //vid
	double t = -1; //
	int e = -1;
	int m = MAX_MESSAGE; //
	bool new_chan = false;  
	vector<FIFORequestChannel*> channels; //vid
	string filename = "";
	
	while ((opt = getopt(argc, argv, "p:t:e:f:m:c")) != -1) {
		switch (opt) {
			case 'p':
				p = atoi (optarg);
				break;
			case 't':
				t = atof (optarg);
				break;
			case 'e':
				e = atoi (optarg);
				break;
			case 'f':
				filename = optarg;
				break;
			case 'm':
				m = atoi(optarg);
				break;
			case 'c':
				new_chan = true;
				break;
		}
	}

	pid_t pid = fork ();

	if(pid == 0){
    	string m_arg = to_string(m);
		execlp("./server", "./server", "-m", m_arg.c_str(), (char*)NULL); 
		perror("execlp"); 
		_exit(1);
	}
	else if (pid < 0 ){
		perror("fork");
		return 1;
	}
	
	//give arguments
	// control channel on stack
    FIFORequestChannel* cont_chan = new FIFORequestChannel("control", FIFORequestChannel::CLIENT_SIDE);
	
	channels.push_back(cont_chan); //vid

	if(new_chan) { 
		MESSAGE_TYPE nc = NEWCHANNEL_MSG;
		channels[0]->cwrite(&nc, sizeof(nc));

		// // create a variable
		char chname[64] = {0};
		//  // cread the rresponse from the server
		int n = channels[0]->cread(chname, sizeof(chname));
		
		// // Push the nerw channel into the vector
        if (n <= 0 || chname[0] == '\0') {
            fprintf(stderr, "Error: new channel request failed.\n");
        } else {
            channels.push_back(new FIFORequestChannel(string(chname), FIFORequestChannel::CLIENT_SIDE));
        }
    }

	FIFORequestChannel* chan = channels.back(); // 

	// example data point request
	if(p != -1 && (t != -1 || e != -1)){
		datamsg meta(p, t, e);
		chan->cwrite(&meta, sizeof(meta));
		double reply = 0.0;
		chan->cread(&reply, sizeof(double));
		cout << "For person " << p << ", at time " << t << ", the value of ecg " << e << " is " << setprecision(10) << reply << endl;
	}

	else if (p != -1 && filename.empty()){
		ofstream out("received/x1.csv");
		if(!out){
			perror("open received/x1.csv");
		} else {
			double curr_time = 0.0;
			for(int i = 0; i < 1000; i++, curr_time += 0.004){
				datamsg msg_lead1(p, curr_time, 1);
				chan->cwrite(&msg_lead1, sizeof(msg_lead1));  //ques
				double ecg1_val = 0.0;
				chan->cread(&ecg1_val, sizeof(double));  //ans

				datamsg msg_lead2(p, curr_time, 2);
				chan->cwrite(&msg_lead2, sizeof(msg_lead2)); //ques
				double ecg2_val = 0.0;
				chan->cread(&ecg2_val, sizeof(double)); //ans

				out << setprecision(10) << curr_time << "," << ecg1_val << "," << ecg2_val << "\n";
			}
			out.close();
		}
	}

	if (!filename.empty()) {
		// Ask for file size
		filemsg fhead(0, 0);
		int header_size = sizeof(filemsg) + (int)filename.size() + 1;
		vector<char> header(header_size);
		memcpy(header.data(), &fhead, sizeof(filemsg));
		strcpy(header.data() + sizeof(filemsg), filename.c_str());

		chan->cwrite(header.data(), header_size);

		int64_t total_bytes = 0;
		chan->cread(&total_bytes, sizeof(total_bytes));

		// Prepare output
		string out_path = "received/" + filename;
		FILE* file_ptr = fopen(out_path.c_str(), "wb");

		if (!file_ptr) {
			perror("fopen file");
		} 
		else {
			// reuse request buffer, just mutate the header per chunk
			vector<char> buffer(m);

			for (int64_t offset = 0; offset < total_bytes; ) {
				int chunk_len = (int)min<int64_t>(m, total_bytes - offset);
				filemsg fpart(offset, chunk_len);
				memcpy(header.data(), &fpart, sizeof(filemsg));

				chan->cwrite(header.data(), header_size);

				int bytes_read = chan->cread(buffer.data(), chunk_len);
				if (bytes_read != chunk_len) {
					fprintf(stderr, "short read (%d != %d)\n", bytes_read, chunk_len);
				}

				if ((int)fwrite(buffer.data(), 1, chunk_len, file_ptr) != chunk_len) {
					fprintf(stderr, "short fwrite\n");
					fclose(file_ptr);
					file_ptr = nullptr;
					break;
				}
				offset += chunk_len;
			}
			if (file_ptr) {
				fclose(file_ptr);
				file_ptr = nullptr;
			}
		}
	}


	// closing the channel    
	MESSAGE_TYPE end_signal = QUIT_MSG;
	for (int idx = (int)channels.size() - 1; idx >= 0; --idx) {
		channels[idx]->cwrite(&end_signal, sizeof(end_signal));
	}

	for (size_t j = 0; j < channels.size(); ++j) {
		FIFORequestChannel* ch = channels[j];
		delete ch;
	}

	int exit_status = 0;
	waitpid(pid, &exit_status, 0);
	return 0;
   
}
