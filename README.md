This is an updated repository for the drop-a-drifter project.
The project was based upon an old iteration of drop-a-drifter that used to run.
The output is NOT meant for search and rescue, we are not assuming any liability on that.
The project was outlined in a text document "drop_a_drifter.txt" in the documentation directory.
This was fed into Claude code to create the various components of the code.
The code uses the 2-d surface output from the West Coast Ocean Forecast System (WCOFS) for the model currents.
The drifter is advected using the oceantracks code.   The ROMS reader was modified to handle the 2-D ROMS output data format.
The compute and data files are run on a machine in the MBARI DMZ so as to not bog down the webserver.
The webserver only generates the request and displays the results.  Requests are each assigned a UUID to keep track.
