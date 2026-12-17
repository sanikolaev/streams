<?php

namespace App\Console\Commands;

use App\Models\Streams;
use App\Services\Curl\KubeService;
use App\Services\StreamsService;
use Illuminate\Console\Command;

class PostUpgradeChart extends Command
{

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'chart:post-upgrade';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Upgrade dynamically created stream resources';


    /**
     * Execute the console command.
     *
     * @return mixed
     * @throws \Exception
     */
    public function handle(KubeService $curlService)
    {
        $streams = Streams::all();
        $failed = false;

        foreach ($streams as $stream) {
            $process = $stream->process;
            $user    = $stream->user;

            $streamService = null;
            try {
                $values = unserialize($process->values);

                if (strpos($values['kafka']['inputTopic'], "{username}") !== false) {
                    $values['kafka']['inputTopic'] = str_replace("{username}", $user->name,
                                                                 $values['kafka']['inputTopic']);
                }

                if (strpos($values['kafka']['outputTopic'], "{username}") !== false) {
                    $values['kafka']['outputTopic'] = str_replace("{username}", $user->name,
                        $values['kafka']['outputTopic']);
                }

                if (strpos($values['kafka']['groupName'], "{username}") !== false) {
                    $values['kafka']['groupName'] = str_replace("{username}", $user->name,
                        $values['kafka']['groupName']);
                }

                $streamService  = new StreamsService($curlService, $stream, $values);
                $streamService->setProcessId($process->id);
                $streamService->upgradeStream();
                if ($streamService->getErrors()) {
                    $failed = true;
                    foreach ($streamService->getErrors() as $error) {
                        $this->error((string)$error);
                    }
                }
            } catch (\Throwable $e) {
                $failed = true;
                $serviceErrors = [];
                if (isset($streamService)){
                    $serviceErrors = $streamService->getErrors();
                }
                echo implode('Uncaught exception <br>',
                    array_merge([$e->getMessage()], $serviceErrors));
            }
        }

        if ($failed) {
            $this->error("One or more stream upgrades failed");
            return self::FAILURE;
        }
        $this->info("Success");

        return self::SUCCESS;
    }


}
